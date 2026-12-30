package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// A second batch in one poll can use only the first batch's remaining
// time, even if the lookup advanced the poll clock past one interval.
func TestWitnessLookupOneBudget(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.pollSeq = 1
	tm.beginEvidenceHoldLocked("dc2", clk.Now())
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{witnessCensusPod("dc1", "witness-a"), witnessCensusPod("dc1", "witness-b")}})
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
	var deadlines []time.Time
	tm.SetPodGoneLookup(func(ctx context.Context, pod string) (bool, error) {
		end, ok := ctx.Deadline()
		if !ok {
			t.Fatal("unbounded GET")
		}
		deadlines = append(deadlines, end)
		clk.Advance(tm.cfg.PollIntervalDuration())
		return true, nil
	})
	for _, name := range []string{"witness-a", "witness-b"} {
		tm.podLocked("dc1", name, clk.Now()).heard = clk.Now().Add(-10 * time.Second)
		tm.lookupGoneWitnessPods(context.Background())
	}
	if len(deadlines) != 2 || !deadlines[0].Equal(deadlines[1]) {
		t.Fatalf("lookup deadlines = %v", deadlines)
	}
}

type unidentifiableGrantSession struct{ mysql.Session }

func (unidentifiableGrantSession) ProbeIdentity(context.Context) (mysql.IdentityProbe, error) {
	return mysql.IdentityProbe{}, mysql.ErrSessionUnsupported
}

func TestAdmissionWithoutIdentityOrHold(t *testing.T) {
	tm, _, peer, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	ctx := context.Background()
	sess, err := peer.PinSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if tm.heldSite("dc2") {
		t.Fatal("setup: unexpected existing hold")
	}
	dispatch, err := tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, unidentifiableGrantSession{sess}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if g, ok := tm.fence.unrecorded["dc2"]; !ok || g.pod != "" {
		t.Fatal("missing unnamed admission")
	}
	clk.Advance(time.Second)
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-other"}, clk.Now(), clk.Now())
	tm.settleHolds()
	if tm.heldSite("dc2") {
		t.Fatal("demoted an admitted target")
	}
	dispatch.withdraw()
	if !tm.heldSite("dc2") {
		t.Fatal("withdrawal did not restore proof work")
	}
}

func TestConfirmUnknownRelease(t *testing.T) {
	for _, tc := range []string{"confirmed", "compacted", "active", "wrong generation", "other survivor", "unfenced", "recent", "heard during write", "store denied", "no record"} {
		t.Run(tc, func(t *testing.T) {
			tm, _, peer, clk := newGateTopologyManager(t)
			peer.superReadOnly = tc != "unfenced"
			pollN(tm, 3)
			clk.Advance(time.Second)
			tm.observeSQL("dc2", mysql.IdentityProbe{}, clk.Now(), clk.Now())
			if tc == "compacted" {
				p := tm.fence.releaseProofs["dc2"]
				p.anonymousWritable = time.Time{}
				p.compactedWritable, p.compactedUntil = true, clk.Now()
				tm.putReleaseProofLocked("dc2", p)
			}
			if tc == "no record" {
				tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
				if !tm.writerDirtyLocked() {
					t.Fatal("the confirmation needs a record generation")
				}
				return
			}
			clk.Advance(time.Second)
			if tc != "recent" {
				clk.Advance(3 * time.Minute)
			}
			// Supply a fresh identified poll of the serving peer.
			pollN(tm, 2)
			if tc == "unfenced" {
				tm.sites[1].superReadOnly = false
			}
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}, generation: 7, stored: `{"v":1,"generation":7,"site":"dc1","pods":[{"pod":"mysql-dc1-old"}]}`}
			req := confirmPodGoneRequest{Site: "dc2", Survivor: gatePod("dc2"), Record: 7}
			if tc == "wrong generation" {
				req.Record++
			}
			if tc == "other survivor" {
				req.Survivor = "other"
			}
			if tc == "active" {
				view := tm.podGoneView("dc2")
				view.active = req.Site
				if state, _ := tm.decidePodGoneLocked("request", req, view, false); state != podGoneRefused {
					t.Fatal("accepted an active site")
				}
				return
			}
			stored := false
			tm.SetFailoverStateRecorder(writerRecorderFunc(func(w LastWriterWrite) error {
				if w.Request != "" {
					stored = true
					if tc == "heard during write" {
						clk.Advance(time.Second)
						tm.observeSQL("dc2", mysql.IdentityProbe{}, clk.Now(), clk.Now())
					}
					if tc == "store denied" {
						return context.DeadlineExceeded
					}
				}
				return nil
			}))
			tm.notePodGoneRequest("request")
			state, msg := tm.confirmPodGone(context.Background(), "request", req)
			p := tm.fence.releaseProofs["dc2"]
			if tc == "confirmed" || tc == "compacted" {
				if !stored || state != podGoneDone || !p.anonymousWritable.IsZero() || !p.compactedUntil.IsZero() || p.compactedWritable {
					t.Fatalf("confirmation failed: %d %s", state, msg)
				}
				if _, ok := tm.fence.unrecorded["dc2"]; ok {
					t.Fatal("confirmation invented an admission for the survivor")
				}
				if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
					t.Fatalf("still blocked: %+v", b)
				}
			} else if state == podGoneDone || p.anonymousWritable.IsZero() {
				t.Fatalf("improper discharge: %d %s", state, msg)
			}
			if (tc == "store denied" || tc == "heard during write") && !stored {
				t.Fatal("did not exercise storage race")
			}
		})
	}
}

func TestUnknownReleaseGenerationOnlyForPeer(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{""}}
	tm.noteReleaseProbeLocked("dc1", "", tm.clock.Now(), true)
	if tm.writerDirtyLocked() {
		t.Fatal("ordinary unidentified primary read requested a new generation")
	}
	tm.beginEvidenceHoldLocked("dc1", tm.clock.Now())
	if !tm.writerDirtyLocked() {
		t.Fatal("evidence hold needs a confirmation generation")
	}
}

func TestLongHostnameReleaseBinding(t *testing.T) {
	for _, tc := range []string{"continuous UID", "unknown at read", "conflict", "other candidate", "empty", "never listed", "also anonymous"} {
		t.Run(tc, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			name := strings.Repeat("x", maxPodHostnameLen)
			pod := witnessCensusPod("dc2", name)
			if tc != "unknown at read" && tc != "never listed" {
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{pod}})
			}
			clk.Advance(time.Second)
			start := clk.Now()
			host := name
			if tc == "empty" {
				host = ""
			}
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: host}, start, start)
			if tc == "also anonymous" {
				tm.observeSQL("dc2", mysql.IdentityProbe{}, start, start)
			}
			clk.Advance(time.Second)
			if tc == "conflict" {
				pod.UID = "another"
			}
			list := []ListedPod{pod}
			if tc == "other candidate" {
				list = append(list, witnessCensusPod("dc2", name+"-more"))
			}
			if tc != "never listed" {
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: list})
			}
			proof := tm.fence.releaseProofs["dc2"]
			if tc == "continuous UID" {
				if r := proof.pods[name]; !r.writable || !r.probeStart.Equal(start) || !proof.anonymousWritable.IsZero() {
					t.Fatal("same UID on both sides did not retain original read time")
				}
			} else if !proof.anonymousWritable.Equal(start) {
				t.Fatal("unresolved original was attributed to a later pod")
			}
		})
	}
}
