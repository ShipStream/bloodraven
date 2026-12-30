package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The cache saw the serving pod before the bound. Deliver that snapshot
// after the bound, while only the live API knows about a new sibling.
func TestGrantListingFresh(t *testing.T) {
	for _, mode := range []string{"cache only", "error", "other group", "incomplete", "sibling", "new deadline"} {
		t.Run(mode, func(t *testing.T) {
			tm, a, _, clk := grantProofFixture(t)
			raw := strings.Replace(grantGolden, `"site":"dc2","pod":"b"`, `"site":"dc1","pod":""`, 1)
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
			store := &grantRecoveryStore{raw: raw}
			tm.SetFailoverStateRecorder(store)
			cached := []ListedPod{{Site: "dc1", Name: a.hostname}}
			pollN(tm, 3)
			clk.Advance(2 * time.Minute)
			witness := func() {
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
			}
			witness()
			listClearPods(tm, cached...)
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: cached})
			calls := 0
			if mode != "cache only" {
				tm.listGrantPods = func(context.Context) (types.UID, []ListedPod, error) {
					calls++
					switch mode {
					case "error":
						return "u", cached, errors.New("API unavailable")
					case "other group":
						return "v", cached, nil
					case "incomplete":
						return "u", append(cached, ListedPod{Name: "unassigned"}), nil
					case "sibling":
						return "u", append(cached, ListedPod{Site: "dc1", Name: "new"}), nil
					default:
						// A clear becomes possible while the list is in flight.
						// Its response arrives *after* the new deadline.
						tm.fence.mu.Lock()
						tm.noteClearPodLocked("dc1", "", clk.Now().Add(time.Second))
						tm.fence.mu.Unlock()
						clk.Advance(2 * time.Second)
						return "u", cached, nil
					}
				}
			}
			tm.driveProofs(t.Context())
			if mode != "cache only" && calls != 1 {
				t.Fatalf("got %d direct reads", calls)
			}
			if mode == "sibling" && !tm.grantPodListedLocked("dc1", "new") {
				t.Fatal("fresh-only sibling was lost")
			}
			if !strings.Contains(store.raw, `"grants"`) {
				t.Fatal("a stale, incomplete or unproven listing retired the grant")
			}
			tm.listGrantPods = func(context.Context) (types.UID, []ListedPod, error) {
				return "u", cached, nil
			}
			if mode == "sibling" {
				clk.Advance(10 * time.Second)
				witness()
				tm.driveProofs(t.Context())
				if !strings.Contains(store.raw, `"grants"`) {
					t.Fatal("omission proved a sibling stopped")
				}
			}
			clk.Advance(2 * time.Minute)
			witness()
			tm.driveProofs(t.Context())
			if strings.Contains(store.raw, `"grants"`) {
				t.Fatalf("fresh list and witnessed silence did not settle: %s", store.raw)
			}
		})
	}
}

// Exercise the evidence without an active writer. A permanent end covers
// one identity. A lease expiry older than the grant proof needs a new
// witness, even when the first expiry is still cached.
func TestGrantSiteProofWithoutPrimary(t *testing.T) {
	for _, mode := range []string{"named", "unnamed", "previous unnamed", "early expiry"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			g := lastWriterGrantJSON{Site: "dc2", Pod: "b", PreviousPods: []string{"old"}, At: clk.Now()}
			switch mode {
			case "unnamed":
				g.Pod = ""
			case "previous unnamed":
				g.PreviousPods = []string{"old", ""}
			}
			tm.groupUID = "u"
			tm.restoreGrantLocked(g, clk.Now())
			list := []ListedPod{{Site: "dc2", Name: "old"}, {Site: "dc2", Name: "b"}}
			first := clk.Now()
			listClearPods(tm, list...)
			reason := endedTerminated
			if mode == "early expiry" {
				reason = endedLeaseExpired
			}
			tm.noteEndedLocked("dc2", "old", reason, clk.Now())
			tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
			clk.Advance(2 * time.Minute)
			c := grantCheck{site: "dc2", grant: tm.fence.unrecorded["dc2"]}
			if tm.grantSiteProvenLocked(c, clk.Now()) {
				t.Fatal("the informer supplied a positive proof")
			}
			tm.SetGrantPodListForSim("u", list)
			if !tm.readGrantListing(t.Context(), &c, clk.Now()) {
				t.Fatal("could not list pods without an active primary")
			}
			if mode == "early expiry" {
				if got := tm.fence.releaseProofs["dc2"].pods["old"].firstListed; !got.Equal(first) {
					t.Errorf("relisting a previously known pod restarted silence at %v, want %v", got, first)
				}
			}
			if tm.grantSiteProvenLocked(c, clk.Now()) != (mode == "named") {
				t.Fatal("wrong witness-free result")
			}
			sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
			if !tm.grantSiteProvenLocked(c, clk.Now()) {
				t.Fatal("fresh witnessed silence did not discharge the old obligation")
			}
			if mode == "early expiry" {
				// The final check must still cover an answer to a prior
				// pod, even if the deadline has passed by commit time.
				tm.noteClearPodLocked("dc2", "old", clk.Now().Add(time.Second))
				clk.Advance(2 * time.Second)
				if tm.grantSiteProvenLocked(c, clk.Now()) {
					t.Fatal("accepted a list from before the sibling's deadline")
				}
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				if !tm.readGrantListing(t.Context(), &c, clk.Now()) || !tm.grantSiteProvenLocked(c, clk.Now()) {
					t.Fatal("post-deadline list and witness did not discharge the sibling")
				}
			}
			podReport{site: "dc2", pod: "other", state: sidecar.FenceStateFailed}.ask(tm)
			if tm.grantSiteProvenLocked(c, clk.Now()) {
				t.Fatal("standing failure was ignored")
			}
		})
	}
}

func TestGrantConfirmPreviousUnnamed(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	const survivor = "mysql-dc2-current"
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	tm.restoreGrantLocked(lastWriterGrantJSON{Site: "dc2", Pod: survivor, PreviousPods: []string{"old", ""}, At: clk.Now()}, clk.Now())
	clk.Advance(2 * time.Minute)
	req := confirmPodGoneRequest{Site: "dc2", Survivor: survivor}
	if st, msg := tm.decidePodGoneLocked("confirm", req, podGoneView{polled: survivor}, true); st != podGoneStands {
		t.Fatalf("unknown previous pod could not be confirmed: %s", msg)
	}
	want := tm.podGoneContentLocked(req)
	tm.podGoneLocked(req)
	got := tm.writerContentLocked(tm.fence.writer.event)
	if writerContentKey(got) != writerContentKey(want) || len(got.Grants) != 1 || got.Grants[0].Pod != survivor ||
		len(got.Grants[0].PreviousPods) != 0 || !tm.stoppedLocked("dc2", "old") || tm.stoppedLocked("dc2", survivor) {
		t.Fatalf("survivor must retain the grant alone: stored %+v, live %+v", want, got)
	}
}

// The administrator vouches for every sibling, never for the survivor.
// Anonymous SQL evidence and a grant can coexist on the same site.
func TestGrantConfirmAnonymousRelease(t *testing.T) {
	const survivor = "mysql-dc2-current"
	for _, pod := range []string{"", survivor, "mysql-dc2-lost"} {
		t.Run("grant="+pod, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
			tm.restoreGrantLocked(lastWriterGrantJSON{Site: "dc2", Pod: pod, At: clk.Now(), ClearsAcknowledgedForUID: "original"}, clk.Now())
			tm.noteReleaseProbeLocked("dc2", "", clk.Now(), true)
			clk.Advance(3 * time.Minute)
			req := confirmPodGoneRequest{Site: "dc2", Survivor: survivor}
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: survivor, ReadOnly: true}, clk.Now(), clk.Now())
			half := podGoneView{polled: survivor, seen: clk.Now(), fenced: true}
			if st, _ := tm.decidePodGoneLocked("request", req, half, true); st != podGoneWaiting {
				t.Fatal("a read with only read_only on confirmed the survivor's fence")
			}
			clk.Advance(time.Second)
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: survivor, ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
			view := podGoneView{polled: survivor, seen: clk.Now()}
			if st, _ := tm.decidePodGoneLocked("request", req, view, true); st != podGoneWaiting {
				t.Fatal("a grant bypassed the survivor's fence check")
			}
			view.fenced = true
			if st, msg := tm.decidePodGoneLocked("request", req, view, true); st != podGoneStands {
				t.Fatalf("fenced survivor refused: %s", msg)
			}
			stored := tm.podGoneContentLocked(req)
			tm.podGoneLocked(req)
			live := tm.writerContentLocked(tm.fence.writer.event)
			if writerContentKey(live) != writerContentKey(stored) || tm.fence.releaseProofs["dc2"].unknownRelease() ||
				tm.stoppedLocked("dc2", survivor) {
				t.Fatalf("inconsistent confirmation: stored %+v live %+v", stored, live)
			}
			if pod != "" && pod != survivor {
				if len(stored.Grants) != 0 || !tm.stoppedLocked("dc2", pod) {
					t.Fatalf("sibling's grant transferred to the survivor: %+v", stored)
				}
			} else if len(stored.Grants) != 1 || stored.Grants[0].Pod != survivor ||
				(stored.Grants[0].ClearsAcknowledgedForUID == "original") != (pod == survivor) {
				t.Fatalf("lost grant or misattributed receipt: %+v", stored)
			}
		})
	}
}

func TestGrantTransientStop(t *testing.T) {
	for _, state := range []sidecar.FenceState{sidecar.FenceStateAbsent, sidecar.FenceStateKilled} {
		t.Run(string(state), func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: grantGolden}, "u", nil, FailoverRecord{})
			c := grantCheck{site: "dc2", grant: tm.fence.unrecorded["dc2"], added: clk.Now(), token: "grant"}
			clk.Advance(2*tm.cfg.SidecarFence.RequestTimeout() + time.Second)
			relay := func() {
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced},
					sidecar.PeerFenceReport{Site: "dc2", Pod: "b", Fence: sidecar.FenceReport{State: state}})
			}
			relay()
			if tm.grantPodProofLocked(c) {
				t.Fatal("relayed stop bypassed the sender bound")
			}
			direct := podReport{site: "dc2", pod: "b", token: c.token, state: state}
			direct.ask(tm)
			if tm.grantPodProofLocked(c) {
				t.Fatal("early token treated a transient stop as permanent")
			}
			clk.Advance(time.Minute)
			relay()
			if tm.grantPodProofLocked(c) {
				t.Fatal("fresh relay aged the old token into a grant proof")
			}
			direct.ask(tm)
			if !tm.grantPodProofLocked(c) {
				t.Fatal("fresh matching token refused")
			}
		})
	}
}

func TestGrantRestorePreviousContact(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	now := clk.Now()
	at := now.Add(-time.Hour)
	tm.noteEndedLocked("dc2", "confirmed", endedConfirmed, now.Add(-time.Minute))
	tm.restoreGrantLocked(lastWriterGrantJSON{Site: "dc2", Pod: "b", At: at, PreviousPods: []string{"old", "confirmed", ""}}, now)
	for _, name := range []string{"b", "old"} {
		p := tm.fence.pods["dc2"][name]
		if p == nil || !p.grantedAt.Equal(at) || !p.heard.Equal(now) || !tm.endStandsLocked(p, now.Add(-time.Minute), now) {
			t.Fatalf("wrong grant or cold contact time for %s: %+v", name, p)
		}
	}
	if !tm.stoppedLocked("dc2", "confirmed") || !tm.fence.unaddressedAt["dc2"].Equal(now) {
		t.Fatal("lost a later confirmation or the cold unknown-pod bound")
	}
}

func TestGrantMemberAckRequiresRemoval(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: grantGolden}, "u", nil, FailoverRecord{})
	store := &grantRecoveryStore{raw: grantGolden}
	tm.SetFailoverStateRecorder(store)
	tm.publishDemotion([]string{"dc2"}, "dc1")
	clk.Advance(tm.cfg.SidecarFence.RequestTimeout() + time.Second)
	report := &sidecar.SidecarReport{Site: "dc2", Pod: "b", Protocol: sidecar.FenceProtocol, Terminating: true,
		DemoteToken: tokenOf(t, tm, "dc2"), Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}}
	req := AuxRequest{Accepted: true}
	if a, _ := tm.AnswerActiveSiteFrom(report, req); a.AckTerminated != "" {
		t.Fatal("member acknowledged an unlisted grant pod before removal")
	}
	req.Listed = []ListedPod{{Site: "dc2", Name: "b", Ending: true}}
	if a, _ := tm.AnswerActiveSiteFrom(report, req); a.AckTerminated != "" {
		t.Fatal("acknowledged a permanent end before storage")
	}
	if err := tm.flushLastWriter(t.Context()); err != nil || strings.Contains(store.raw, `"grants"`) {
		t.Fatalf("removal failed: %v %s", err, store.raw)
	}
	if a, _ := tm.AnswerActiveSiteFrom(report, req); a.AckTerminated != "b" {
		t.Fatal("durable end was not acknowledged")
	}
}
