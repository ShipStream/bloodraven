package controller

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/mysql"
)

type confirmBetweenReads struct {
	*mockMySQL
	after func()
}

func (m *confirmBetweenReads) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	id, err := m.mockMySQL.ProbeIdentity(ctx)
	if m.after != nil {
		f := m.after
		m.after = nil
		f()
	}
	return id, err
}

func TestConfirmSplitSurvivorEvidence(t *testing.T) {
	for _, during := range []bool{false, true} {
		when := "before write"
		if during {
			when = "during write"
		}
		t.Run(when, func(t *testing.T) {
			tm, _, peer, clk := newGateTopologyManager(t)
			peer.superReadOnly = true
			pollN(tm, 3)
			clk.Advance(time.Second)
			anon := func() { tm.observeSQL("dc2", mysql.IdentityProbe{}, clk.Now(), clk.Now()) }
			pinReadOnly := func() {
				clk.Advance(time.Second)
				peer.mu.Lock()
				peer.superReadOnly = false
				peer.mu.Unlock()
				if _, err := tm.probeReleasePeer(context.Background(), "dc2", peer); err != nil {
					t.Fatal(err)
				}
			}
			if during {
				anon()
				clk.Advance(time.Second)
				pollN(tm, 1) // both flags were on after the anonymous read
			} else {
				tm.sites[1].mysql = &confirmBetweenReads{peer, func() {
					// Both flags were sampled before this evidence, but the batch
					// publishes lastSeen after it.
					clk.Advance(10 * time.Millisecond)
					anon()
					clk.Advance(10 * time.Millisecond)
					peer.mu.Lock()
					peer.superReadOnly = false
					peer.mu.Unlock()
				}}
				pollN(tm, 1)
				pinReadOnly() // newer start, only one flag on
			}
			clk.Advance(3 * time.Minute)
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}, generation: 7, stored: `{"v":1,"generation":7,"site":"dc1","pods":[{"pod":"mysql-dc1-old"}]}`}
			req := confirmPodGoneRequest{Site: "dc2", Survivor: gatePod("dc2"), Record: 7}
			wrote := false
			tm.SetFailoverStateRecorder(writerRecorderFunc(func(w LastWriterWrite) error {
				if w.Request != "" {
					wrote = true
					if during {
						pinReadOnly()
					}
				}
				return nil
			}))
			tm.notePodGoneRequest("request")
			if !tm.fence.releaseProofs["dc2"].unknownRelease() {
				t.Fatal("setup: missing anonymous evidence")
			}
			state, msg := tm.confirmPodGone(context.Background(), "request", req)
			if state == podGoneDone || !tm.fence.releaseProofs["dc2"].unknownRelease() || wrote != during {
				t.Fatalf("split observations did not hold confirmation: %s, wrote=%v", msg, wrote)
			}
		})
	}
}

func TestConfirmDifferentLiveUID(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	k := podKey{"dc1", "mysql-dc1-transient"}
	tm.observeSQL(k.site, mysql.IdentityProbe{Hostname: k.pod, ReadOnly: true}, clk.Now(), clk.Now())
	tm.beginEvidenceHoldLocked("dc2", clk.Now())
	a := witnessCensusPod(k.site, k.pod)
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{a}})
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
	calls := 0
	tm.podGone = func(context.Context, string) (types.UID, bool, error) {
		calls++
		if calls == 1 {
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{a}})
			return "replacement", false, nil
		}
		return "", true, nil
	}
	clk.Advance(time.Minute)
	tm.lookupGoneWitnessPods(context.Background())
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
	clk.Advance(time.Minute)
	tm.lookupGoneWitnessPods(context.Background())
	if !tm.fence.podLookups[k].conflict || !tm.fence.pods[k.site][k.pod].goneAt.IsZero() {
		t.Fatalf("lost live UID conflict: calls=%d lookup=%+v goneAt=%v", calls, tm.fence.podLookups[k], tm.fence.pods[k.site][k.pod].goneAt)
	}
}
