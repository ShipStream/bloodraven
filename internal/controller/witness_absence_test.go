package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// During an outage both sites lose a pod. dc2's old SQL writer needs
// a witness. A short-lived dc1 sibling can appear between informer
// snapshots and be heard only through @@hostname.
func TestVerifyMissingWitnessUID(t *testing.T) {
	for _, mode := range []string{"none", "listed", "SQL only"} {
		t.Run(mode, func(t *testing.T) {
			tm, src, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			peer.superReadOnly = true
			const transient = "mysql-dc1-transient"
			const old = "mysql-dc2-old"
			current := []ListedPod{{Site: "dc1", Name: src.hostname, UID: "dc1"}, {Site: "dc2", Name: peer.hostname, UID: "dc2"}}
			before := append(slices.Clone(current), ListedPod{Site: "dc2", Name: old, UID: "old"})
			if mode == "listed" {
				before = append(before, ListedPod{Site: "dc1", Name: transient, UID: "transient"})
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: before})
			if mode != "none" {
				tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: transient, ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
			}
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: old}, clk.Now(), clk.Now())
			var gone time.Time
			gets := 0
			tm.SetPodGoneLookup(func(_ context.Context, pod string) (bool, error) {
				if pod != transient && pod != old {
					return false, nil
				}
				if pod == transient {
					gets++
					if gone.IsZero() {
						gone = clk.Now()
					}
				}
				return false, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, pod)
			})
			for poll := 1; poll <= 1200; poll++ {
				clk.Advance(2 * time.Second)
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: current})
				if poll%2 == 1 {
					for _, site := range []string{"dc1", "dc2"} {
						sidecarAsks(tm, site, time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
					}
				}
				pollN(tm, 1)
				if mockWritable(peer) || strings.Contains(logs.String(), "authorized at the legacy deadline") {
					t.Fatal("unexpected peer or legacy grant")
				}
				if mockWritable(src) {
					if mode != "none" && (gets == 0 || clk.Now().Before(gone.Add(gateTiming.AttestationTTL()))) {
						t.Fatalf("recovered before attestation expiry, GETs=%d", gets)
					}
					t.Logf("recovered on poll %d, GETs=%d", poll, gets)
					if poll > 31 {
						t.Fatalf("recovery delayed beyond the fence window, poll %d", poll)
					}
					return
				}
			}
			t.Fatalf("zero writers after 1200 polls, GETs=%d retained=%t", gets, tm.fence.pods["dc1"][transient] != nil)
		})
	}
}

// Exercise just the census, including changes while the locks are
// dropped for the API call. A late listing cancels even a completed GET.
func TestGoneWitnessNameRecheck(t *testing.T) {
	for _, tc := range []string{
		"absent", "exact 63", "truncated sibling", "conflicting UID", "listed without UID",
		"listed during GET", "heard during GET", "listed after GET",
		"GET error", "wrong name", "present then gone", "other site",
	} {
		t.Run(tc, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			name := "mysql-dc1-silent"
			if tc == "exact 63" || tc == "truncated sibling" {
				name = strings.Repeat("x", maxPodHostnameLen)
			}
			k := podKey{"dc1", name}
			p := tm.podLocked(k.site, k.pod, clk.Now())
			p.heard = clk.Now()
			tm.beginEvidenceHoldLocked("dc2", clk.Now())
			clk.Advance(time.Minute)
			list := func(pod ListedPod) { tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{pod}}) }
			pod := ListedPod{Site: k.site, Name: name}
			switch tc {
			case "exact 63", "truncated sibling":
				pod.UID = "first"
				list(pod)
				if tc == "truncated sibling" {
					list(ListedPod{Site: k.site, Name: name + "-more", UID: "sibling"})
				}
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
			case "conflicting UID":
				pod.UID = "first"
				list(pod)
				pod.UID = "second"
				list(pod)
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
			case "listed without UID":
				list(pod)
			case "other site":
				list(ListedPod{Site: "dc2", Name: name, UID: "wrong-site"})
			}
			calls := 0
			tm.SetPodGoneLookup(func(_ context.Context, requested string) (bool, error) {
				if requested != name {
					t.Fatalf("unexpected lookup %q", requested)
				}
				calls++
				switch tc {
				case "GET error":
					return false, context.DeadlineExceeded
				case "wrong name":
					return false, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "wrong")
				case "listed during GET":
					list(pod)
				case "heard during GET":
					tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: name, ReadOnly: true}, clk.Now(), clk.Now())
				case "present then gone":
					return calls > 1, nil
				}
				return true, nil
			})
			tm.lookupGoneWitnessPods(context.Background())
			if tc == "listed after GET" {
				if p.goneAt.IsZero() {
					t.Fatal("setup: missing NotFound")
				}
				list(pod)
			}
			if tc == "present then gone" {
				if !p.goneAt.IsZero() {
					t.Fatal("present witness was counted as gone")
				}
				clk.Advance(time.Minute)
				tm.lookupGoneWitnessPods(context.Background())
			}
			want := tc == "absent" || tc == "present then gone" || tc == "exact 63"
			if got := !p.goneAt.IsZero(); got != want {
				t.Fatalf("goneAt=%v calls=%d, want gone=%t", p.goneAt, calls, want)
			}
			if (tc == "listed during GET" || tc == "heard during GET" || tc == "GET error" || tc == "wrong name") && calls == 0 {
				t.Fatal("setup: no GET")
			}
		})
	}
}

// A live GET of a SQL-only witness may precede the first listing.
// It can reveal a conflict but cannot establish the UID for a grant.
func TestGoneWitnessLiveGETBeforeListing(t *testing.T) {
	for _, changed := range []bool{false, true} {
		tm, _, _, clk := newGateTopologyManager(t)
		k := podKey{"dc1", "mysql-dc1-short"}
		tm.observeSQL(k.site, mysql.IdentityProbe{Hostname: k.pod, ReadOnly: true}, clk.Now(), clk.Now())
		tm.beginEvidenceHoldLocked("dc2", clk.Now())
		calls := 0
		tm.podGone = func(context.Context, string) (types.UID, bool, error) {
			calls++
			if calls == 1 {
				return "first", false, nil
			}
			return "", true, nil
		}
		clk.Advance(time.Minute)
		tm.lookupGoneWitnessPods(context.Background())
		if calls != 1 || tm.fence.podLookups[k].uid != "" {
			t.Fatal("live GET became a legacy UID")
		}
		if changed {
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Name: k.pod, Site: k.site, UID: "second"}}})
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
		}
		clk.Advance(time.Minute)
		tm.lookupGoneWitnessPods(context.Background())
		if gone := !tm.fence.pods[k.site][k.pod].goneAt.IsZero(); gone == changed {
			t.Fatalf("changed=%v calls=%d witness gone=%v", changed, calls, gone)
		}
	}
}

// The follower fence restore reads flags without @@hostname. A later
// identified poll may have reached a replacement.
func TestRotationRestoreWritableSurvivesReplacement(t *testing.T) {
	tm, _, replacement, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	old := newRotMySQL(false)
	old.tm = tm
	old.mockMySQL.readOnly = false
	tm.sites[1].mysql = old
	tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {kind: followerKeyRotate}}
	tm.restoreOwedFollowerFences(context.Background())
	if old.writes() != 0 || !slices.Contains(tm.writableElsewhere("dc1"), "dc2") {
		t.Fatal("setup: missing writable restore observation")
	}
	tm.sites[1].mysql = replacement
	clk.Advance(2 * time.Second)
	pollN(tm, 2)
	if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
		t.Fatal("read-only replacement erased the restore's anonymous writable read")
	}
	clk.Advance(2 * time.Minute)
	if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
		t.Fatal("anonymous writable read aged out without proof")
	}
	tm.fence.mu.Lock()
	tm.noteReleaseProofLocked("dc2", clk.Now(), false)
	tm.fence.mu.Unlock()
	if slices.Contains(tm.writableElsewhere("dc1"), "dc2") {
		t.Fatal("site proof did not cover anonymous read")
	}
}
