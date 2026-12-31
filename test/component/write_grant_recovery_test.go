package component

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/dst"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

func grantSnapshot(uid, pod string, at time.Time) string {
	return fmt.Sprintf(`{"v":1,"groupUID":%q,"generation":2,"site":"dc1","pods":[{"pod":"mysql-dc1-a"}],"grants":[{"site":"dc2","pod":%q,"at":%q,"by":"handoff"}]}`, uid, pod, at.UTC().Format(time.RFC3339))
}

// An old process lost the reply to the write and could not store the
// withdrawal. The target never stops reporting and cannot age out.
func TestWriteGrantRecovery(t *testing.T) {
	for _, mode := range []string{"warm", "cold", "token", "replacement", "unreadable", "leadership lost", "CAS unavailable", "missing UUID"} {
		t.Run(mode, func(t *testing.T) {
			h := newPFHarness(t, pfOpts{podGate: true})
			at := h.clk.Now()
			raw := grantSnapshot("stable-group", "mysql-dc2-a", at)
			if mode == "unreadable" {
				raw = "{"
			}
			h.store.SetAnnotations(map[string]string{v1beta1.LastWriterAnnotation: raw})
			if mode == "replacement" {
				h.tgt.hostname = "mysql-dc2-b"
			}
			h.newProcess()
			if mode == "unreadable" {
				h.tm.SetGrantPodListForSim("stable-group", []controller.ListedPod{{Site: "dc1", Name: "mysql-dc1-a"}, {Site: "dc2", Name: "mysql-dc2-a"}})
			}
			if mode == "cold" || mode == "token" {
				h.tm.SetFenceGateCoverageForTest(at)
			}
			if mode == "leadership lost" {
				h.tm.SetLeadershipHeldSince(func() time.Time { return time.Time{} })
			}
			if mode == "CAS unavailable" {
				h.stateDenied.Store(true)
			}
			tick := func() {
				// The ordinary floor uses the informer census. Only the
				// separate API snapshot above can certify a site grant.
				h.tm.NoteLegacyEvidence(controller.LegacyEvidence{Listed: []controller.ListedPod{
					{Site: "dc1", Name: h.src.hostname}, {Site: "dc2", Name: h.tgt.hostname},
				}})
				h.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-a", Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
				h.tick()
			}
			for range 4 {
				tick()
			}
			open := func() bool { return len(controller.LastWriterGrants(h.store.Object())) > 0 }
			if !open() {
				t.Fatal("a read-only answer alone retired the grant")
			}
			checkClaim := func(want bool) {
				u, err := h.tm.BeginOrderedUpdateForSim()
				if err != nil {
					t.Fatal(err)
				}
				defer u.FinishOrderedUpdateForSim()
				if ok, err := u.ClaimOrderedUpdateForSim(t.Context()); err != nil || ok != want {
					t.Errorf("ordered update admitted %t, want %t: %v", ok, want, err)
				}
			}
			checkClaim(false)
			if mode == "missing UUID" {
				h.tgt.setServerUUID("")
			}
			if mode == "token" {
				a := h.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-a", Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
				site, token := soleDemotion(t, a)
				if site != "dc2" || token == "" {
					t.Fatalf("missing grant demotion: %+v", a)
				}
				h.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-a", Protocol: sidecar.FenceProtocol, DemoteToken: token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
				tick()
				if !open() {
					t.Fatal("cold token retired before the restart floor")
				}
				h.clk.Advance(30 * time.Second)
				// A clear deadline can renew the evidence publication.
				tick()
				if current, ok := h.tm.SidecarActiveSite(nil).DemotionOf("dc2"); ok {
					token = current
				}
				h.clk.Advance(3 * time.Second)
				h.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-a", Protocol: sidecar.FenceProtocol, DemoteToken: token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
				tick()
			} else {
				for range 30 {
					tick()
				}
			}
			if mode == "replacement" || mode == "leadership lost" || mode == "missing UUID" {
				if !open() {
					t.Error("retired without proof on exact pod and valid leadership")
				}
				checkClaim(false)
				return
			}
			if mode == "CAS unavailable" {
				if !open() {
					t.Error("grant removed without storage")
				}
				checkClaim(false)
				h.stateDenied.Store(false)
				for range 12 {
					tick()
				}
			}
			if mode == "unreadable" {
				for range 60 {
					tick()
				}
			}
			if open() {
				t.Fatalf("live, fenced standby still blocks maintenance: %s", h.store.Object().Annotations[v1beta1.LastWriterAnnotation])
			}
			if site, pods, _ := controller.LastWriterPods(h.store.Object()); site != "dc1" || !slices.Contains(pods, "mysql-dc1-a") {
				t.Fatalf("lost active writer: %s %v", site, pods)
			}
			if _, token := soleDemotion(t, h.tm.SidecarActiveSite(nil)); token != "" {
				t.Error("demotion outlived CAS")
			}
			checkClaim(true)
			if mode == "warm" || mode == "cold" {
				h.request("dc2")
				h.wantOutcome(h.runUntil(60, terminal), v1beta1.PlannedFailoverOutcomeSucceeded, "")
			}
		})
	}
}

func TestWriteGrantWarning(t *testing.T) {
	h := newPFHarness(t, pfOpts{podGate: true})
	h.store.SetAnnotations(map[string]string{v1beta1.LastWriterAnnotation: grantSnapshot("stable-group", "mysql-dc2-lost", h.clk.Now())})
	h.newProcess()
	rec := record.NewFakeRecorder(100)
	h.tm.SetAttemptEvents(rec, h.store.Object())
	for range 3 {
		h.tick()
	}
	h.request("dc2")
	for range 12 {
		h.pass()
		h.tick()
	}
	n := 0
	for len(rec.Events) > 0 {
		event := <-rec.Events
		if strings.Contains(event, "Warning WriteGrantPending") && strings.Contains(event, "dc2") && strings.Contains(event, "mysql-dc2-lost") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("got %d pending grant warnings, want one", n)
	}
}

func TestWriteGrantBlocksBootstrap(t *testing.T) {
	empty := false
	a := &mockMySQL{hostname: "mysql-dc1-a", readOnly: true, superReadOnly: true, hasUserSchemas: &empty, gtidExecuted: writerGTID}
	b := &mockMySQL{hostname: "mysql-dc2-b", readOnly: true, superReadOnly: true, hasUserSchemas: &empty, gtidExecuted: writerGTID}
	h := newBootstrapHarnessTiming(t, a, b, gateTiming)
	h.tm.SetFenceGateCoverageForTest(h.clock.Now().Add(-time.Hour))
	h.tm.RestoreFailoverStateForSim(durableTestGroup(map[string]string{v1beta1.LastWriterAnnotation: grantSnapshot("lion-uid", "mysql-dc2-a", h.clock.Now())}), noopRecorder())
	h.pollN(6)
	h.tm.Stop()
	if a.writableGrants()+b.writableGrants() != 0 || h.tm.BootstrapPhase() != controller.BootstrapPhaseNone {
		t.Fatalf("seeded beside isolated dc2-a: %v %v phase %s", a.statements(), b.statements(), h.tm.BootstrapPhase())
	}
}

func TestPF_WritableResumeChecksGrantedPod(t *testing.T) {
	for _, mode := range []string{"before poll", "after poll", "excluded", "same pod"} {
		t.Run(mode, func(t *testing.T) {
			h := newPFHarness(t, pfOpts{podGate: true})
			h.request("dc2")
			h.runToPromotingIntent()
			var snapshot *v1beta1.MysqlFailoverGroup
			h.passBlocked(h.tgt.blockOn(t, "SetReadOnly", true), func() { snapshot = h.store.Object(); h.tgt.dropConnections() })
			h.store = dst.NewPlannedStore(snapshot, h.clk)
			h.tgt = newPFMock(pfUUIDB, false, "")
			h.tgt.hostname = "mysql-dc2-b"
			if mode == "same pod" {
				h.tgt.hostname = "mysql-dc2-a"
			}
			h.dns = &mockDNS{}
			h.newProcess()
			if mode == "after poll" {
				for range 3 {
					h.tick()
				}
			}
			if mode == "excluded" {
				h.clk.Advance(4 * time.Second)
				th := &testHarness{tm: h.tm}
				th.askEnding("dc2", "mysql-dc2-a")
			}
			for range 8 {
				h.pass()
			}
			if mode == "same pod" || mode == "excluded" {
				h.wantOutcome(h.runUntil(30, terminal), v1beta1.PlannedFailoverOutcomeSucceeded, "")
				if site, pods, _ := controller.LastWriterPods(h.store.Object()); site != "dc2" || !slices.Equal(pods, []string{h.tgt.hostname}) {
					t.Errorf("settled %s %v instead of %s", site, pods, h.tgt.hostname)
				}
				return
			}
			for range 3 {
				h.tick()
				h.pass()
			}
			obj := h.store.Object()
			if obj.Status.LastFailoverTarget() != "" || h.dns.getCalls() != 0 || !h.holdCondition() {
				t.Errorf("certified replacement beside grant: target %q DNS %d hold %v", obj.Status.LastFailoverTarget(), h.dns.getCalls(), h.holdCondition())
			}
			raw := obj.Annotations[v1beta1.LastWriterAnnotation]
			if !strings.Contains(raw, "mysql-dc2-a") || !strings.Contains(raw, "mysql-dc2-b") {
				t.Errorf("lost writer identity: %s", raw)
			}
		})
	}
}
