package sidecar

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The fence timing a sidecar reports travels as leaseMs, checkMs and peers,
// absent when not reported, and the parser caps it at what any valid
// configuration needs.
func TestActiveSiteQuery_RoundTripsTimingFields(t *testing.T) {
	in := SidecarReport{
		Site:            "iad",
		Protocol:        FenceProtocol,
		Pod:             testPod,
		Fence:           FenceReport{State: FenceStateWritable, AgeMs: 7},
		LeaseTimeoutMs:  20_000,
		CheckIntervalMs: 5_000,
		PeerCount:       2,
	}
	q := ActiveSiteQuery("ns", "fg", &in)
	if q.Get("leaseMs") != "20000" || q.Get("checkMs") != "5000" || q.Get("peers") != "2" {
		t.Fatalf("query %v does not carry the timing under leaseMs, checkMs and peers", q)
	}
	got, ok := ParseSidecarReport(q)
	if !ok || !reflect.DeepEqual(got, in) {
		t.Fatalf("round trip: got %+v (ok %v), want %+v", got, ok, in)
	}

	// Not reported: no parameter, and 0 after parsing.
	none := in
	none.LeaseTimeoutMs, none.CheckIntervalMs, none.PeerCount = 0, 0, 0
	q = ActiveSiteQuery("ns", "fg", &none)
	for _, k := range []string{"leaseMs", "checkMs", "peers"} {
		if q.Has(k) {
			t.Errorf("an unreported value is sent as %s=%q", k, q.Get(k))
		}
	}
	if got, ok := ParseSidecarReport(q); !ok || got.LeaseTimeoutMs != 0 || got.CheckIntervalMs != 0 || got.PeerCount != 0 {
		t.Fatalf("unreported timing: got %+v (ok %v)", got, ok)
	}

	// A protocol 2 operator (its parser, frozen as released) records the
	// report with the new parameters instead of rejecting it.
	if v2, ok := parseSidecarReportV2(ActiveSiteQuery("ns", "fg", &in)); !ok || v2.Site != "iad" {
		t.Fatalf("the protocol 2 parser rejects a report with timing: %+v (ok %v)", v2, ok)
	}

	// Values above the caps are capped: the CRD's 10m lease and 1m peer
	// check interval, and 15 peers (16 sites).
	for _, tc := range []struct {
		key, value string
		get        func(SidecarReport) int64
		want       int64
	}{
		{"leaseMs", "600000", func(r SidecarReport) int64 { return r.LeaseTimeoutMs }, 600_000},
		{"leaseMs", "600001", func(r SidecarReport) int64 { return r.LeaseTimeoutMs }, 600_000},
		{"leaseMs", "9223372036854775807", func(r SidecarReport) int64 { return r.LeaseTimeoutMs }, 600_000},
		{"checkMs", "60000", func(r SidecarReport) int64 { return r.CheckIntervalMs }, 60_000},
		{"checkMs", "3600000", func(r SidecarReport) int64 { return r.CheckIntervalMs }, 60_000},
		{"peers", "15", func(r SidecarReport) int64 { return int64(r.PeerCount) }, 15},
		{"peers", "40", func(r SidecarReport) int64 { return int64(r.PeerCount) }, 15},
		{"peers", "0", func(r SidecarReport) int64 { return int64(r.PeerCount) }, 0},
	} {
		q := ActiveSiteQuery("ns", "fg", &in)
		q.Set(tc.key, tc.value)
		got, ok := ParseSidecarReport(q)
		if !ok || tc.get(got) != tc.want {
			t.Errorf("%s=%s: got %d (ok %v), want %d", tc.key, tc.value, tc.get(got), ok, tc.want)
		}
	}

	// A malformed value rejects the whole report, as for the other fields.
	for _, key := range []string{"leaseMs", "checkMs", "peers"} {
		for _, bad := range []string{"-1", "abc", "1.5", "20s", "0x10", "99999999999999999999"} {
			q := ActiveSiteQuery("ns", "fg", &in)
			q.Set(key, bad)
			if got, ok := ParseSidecarReport(q); ok {
				t.Errorf("%s=%q accepted: %+v", key, bad, got)
			}
		}
	}
}

// The operator's answer carries the pod it addresses and the demotion set
// under activePod and demotes; the protocol 2 keys demote and demoteToken
// are gone.
func TestActiveSiteAnswerWireRoundTrip(t *testing.T) {
	in := ActiveSiteAnswer{
		Namespace:  "ns",
		Group:      "fg",
		ActiveSite: "pdx",
		ActivePod:  "orders-pdx-0",
		Demotes:    []Demotion{{Site: "iad", Token: "op-1:1"}, {Site: "dfw", Token: "op-1:2"}},
		Protocol:   FenceProtocol,
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if got := string(fields["activePod"]); got != `"orders-pdx-0"` {
		t.Errorf("activePod = %s in %s", got, raw)
	}
	if got := string(fields["demotes"]); got != `[{"site":"iad","token":"op-1:1"},{"site":"dfw","token":"op-1:2"}]` {
		t.Errorf("demotes = %s in %s", got, raw)
	}
	for _, gone := range []string{"demote", "demoteToken"} {
		if _, ok := fields[gone]; ok {
			t.Errorf("the answer still carries %q: %s", gone, raw)
		}
	}
	var out ActiveSiteAnswer
	if err := json.Unmarshal(raw, &out); err != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("round trip: got %+v (%v), want %+v", out, err, in)
	}

	// An answer with no pod and no demotion omits both keys.
	raw, err = json.Marshal(ActiveSiteAnswer{Namespace: "ns", Group: "fg", ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true})
	if err != nil {
		t.Fatal(err)
	}
	if s := string(raw); strings.Contains(s, "activePod") || strings.Contains(s, "demotes") {
		t.Errorf("empty pod and set are sent: %s", s)
	}
}

// A relayed view carries the same activePod and demotes.
func TestTopologySnapshotWireRoundTrip(t *testing.T) {
	age := int64(1500)
	in := TopologySnapshot{
		ActiveSite: "pdx",
		ActivePod:  "orders-pdx-0",
		ObservedAt: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		Demotes:    []Demotion{{Site: "iad", Token: "op-1:1"}},
		Protocol:   FenceProtocol,
		AgeMs:      &age,
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["activePod"]) != `"orders-pdx-0"` || string(fields["demotes"]) != `[{"site":"iad","token":"op-1:1"}]` {
		t.Errorf("view %s does not carry activePod and demotes", raw)
	}
	for _, gone := range []string{"demote", "demoteToken"} {
		if _, ok := fields[gone]; ok {
			t.Errorf("the view still carries %q: %s", gone, raw)
		}
	}
	var out TopologySnapshot
	if err := json.Unmarshal(raw, &out); err != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("round trip: got %+v (%v), want %+v", out, err, in)
	}

	// A view relayed through /peer/ping keeps them too.
	ping := PeerPing{Protocol: FenceProtocol, Site: "dfw", View: &in}
	raw, err = json.Marshal(ping)
	if err != nil {
		t.Fatal(err)
	}
	var gotPing PeerPing
	if err := json.Unmarshal(raw, &gotPing); err != nil || gotPing.View == nil || !reflect.DeepEqual(*gotPing.View, in) {
		t.Fatalf("relayed view: got %+v (%v), want %+v", gotPing.View, err, in)
	}
}

func TestActiveSiteAnswer_DemotionOf(t *testing.T) {
	set := []Demotion{{Site: "iad", Token: "t1"}, {Site: "dfw", Token: "t2"}, {Site: "sea"}}
	for _, tc := range []struct {
		name       string
		demotes    []Demotion
		site       string
		wantToken  string
		wantMember bool
	}{
		{"no set", nil, "iad", "", false},
		{"sole member", []Demotion{{Site: "iad", Token: "t1"}}, "iad", "t1", true},
		{"not a member", []Demotion{{Site: "iad", Token: "t1"}}, "pdx", "", false},
		{"first of several", set, "iad", "t1", true},
		{"second of several", set, "dfw", "t2", true},
		{"member without a token", set, "sea", "", true},
		{"empty site", []Demotion{{Token: "t0"}}, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := ActiveSiteAnswer{Demotes: tc.demotes}
			if tok, member := a.DemotionOf(tc.site); tok != tc.wantToken || member != tc.wantMember {
				t.Errorf("ActiveSiteAnswer.DemotionOf(%q) = %q, %v; want %q, %v", tc.site, tok, member, tc.wantToken, tc.wantMember)
			}
			s := TopologySnapshot{Demotes: tc.demotes}
			if tok, member := s.DemotionOf(tc.site); tok != tc.wantToken || member != tc.wantMember {
				t.Errorf("TopologySnapshot.DemotionOf(%q) = %q, %v; want %q, %v", tc.site, tok, member, tc.wantToken, tc.wantMember)
			}
		})
	}
}

func TestPodMatches(t *testing.T) {
	for _, tc := range []struct {
		activePod, myPod string
		want             bool
	}{
		{"", "orders-iad-0", true}, // a site-scoped answer authorizes every pod
		{"", "", true},
		{"orders-iad-0", "orders-iad-0", true},
		{"orders-iad-0", "orders-iad-1", false}, // a replacement pod
		{"orders-iad-0", "", false},             // a sidecar that does not know its pod
	} {
		if got := PodMatches(tc.activePod, tc.myPod); got != tc.want {
			t.Errorf("PodMatches(%q, %q) = %v, want %v", tc.activePod, tc.myPod, got, tc.want)
		}
	}
}

// The cache keeps its own copy of a view's demotion set: a caller that
// reuses its slice does not change what the cache holds.
func TestTopologyCacheCopiesTheDemotionSet(t *testing.T) {
	var c TopologyCache
	demotes := []Demotion{{Site: "iad", Token: "t1"}}
	c.SetView(TopologySnapshot{Demotes: demotes, ObservedAt: time.Unix(1, 0)})
	demotes[0].Token = "changed"
	if tok, _ := c.Snapshot().DemotionOf("iad"); tok != "t1" {
		t.Fatalf("SetView: cached token %q after the caller's change", tok)
	}
	demotes = []Demotion{{Site: "pdx", Token: "t2"}}
	c.AdoptView(TopologySnapshot{Demotes: demotes, ObservedAt: time.Unix(2, 0)})
	demotes[0].Site = "changed"
	if _, member := c.Snapshot().DemotionOf("pdx"); !member {
		t.Fatal("AdoptView: the cached member changed with the caller's slice")
	}
}

// Each tokened member of the cached set is ordered from when the monitor
// learned it: adding a member does not move an existing member's sequence,
// so an answer sent after the monitor learned the first member, but before
// the second was added, may still drop the first.
func TestAddingADemotionMemberKeepsTheOthersSequence(t *testing.T) {
	rig := newFenceRig(t)
	beforePDX := rig.fm.nextViewSeq()
	if !rig.fm.adoptPeerView(TopologySnapshot{Demotes: []Demotion{{Site: "pdx", Token: "t9"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()}) {
		t.Fatal("the relayed demotion of pdx was not adopted")
	}
	afterPDX := rig.fm.nextViewSeq()
	rig.clk.Advance(time.Second)
	both := []Demotion{{Site: "pdx", Token: "t9"}, {Site: "dfw", Token: "t1"}}
	if !rig.fm.adoptPeerView(TopologySnapshot{Demotes: both, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()}) {
		t.Fatal("the relayed set of pdx and dfw was not adopted")
	}
	dropsPDX := ActiveSiteAnswer{Demotes: []Demotion{{Site: "dfw", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true}
	if rig.fm.applyOperatorAnswer(beforePDX, dropsPDX, rig.clk.Now(), false) {
		t.Fatal("an answer to a request sent before pdx's demotion was learned dropped it")
	}
	if !rig.fm.applyOperatorAnswer(afterPDX, dropsPDX, rig.clk.Now(), false) {
		t.Fatal("an answer sent after pdx's demotion was learned is held back by dfw's later membership")
	}
	if got := rig.fm.topology.Snapshot(); !isDemotion(got.Demotes, "dfw", "t1") {
		t.Fatalf("view %+v, want only dfw's demotion", got)
	}
}
