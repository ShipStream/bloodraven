package controller

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

func TestGrantDriverExemptions(t *testing.T) {
	for _, mode := range []string{"direct lift", "awaiting poll", "anonymous poll"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, b, clk := grantProofFixture(t)
			pollN(tm, 3)
			store := &grantRecoveryStore{}
			tm.SetFailoverStateRecorder(store)
			if mode == "direct lift" {
				// A seed or repair is protected by the admission, even
				// with independent evidence asking to demote that site.
				tm.noteUnrecordedGrantLocked("dc2", b.hostname, clk.Now())
				tm.noteClearPodLocked("dc2", "old", clk.Now())
			} else {
				tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
			}
			if mode == "awaiting poll" {
				tm.promotionAwaitingPoll = "dc2"
			}
			if mode == "anonymous poll" {
				tm.sites[1].polledPod = ""
			}
			if err := tm.flushLastWriter(t.Context()); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				clk.Advance(10 * time.Second)
				tm.driveProofs(t.Context())
			}
			if mode == "direct lift" {
				if tm.heldSite("dc2") || strings.Contains(store.raw, `"grants"`) {
					t.Fatal("direct lift was demoted or serialized as a handoff")
				}
				return
			}
			if tm.pendingGrantSite("") != "dc2" || mode == "awaiting poll" && tm.heldSite("dc2") {
				t.Fatal("driver overrode an admission or followed an anonymous poll with a pin")
			}
			tm.promotionAwaitingPoll = ""
			clk.Advance(10 * time.Second)
			pollN(tm, 1)
			clk.Advance(10 * time.Second)
			pollN(tm, 1)
			if tm.pendingGrantSite("") != "" {
				t.Fatal("fresh identifying polls did not permit verified retirement")
			}
		})
	}
}

func TestGrantReleaseSettlement(t *testing.T) {
	for _, op := range []string{"rollback", "abort"} {
		t.Run(op, func(t *testing.T) {
			// The source is behind its fence and the target has only
			// cleared super_read_only. Neither server accepts writes.
			var tm *TopologyManager
			var release func() bool
			var by, name string
			if op == "rollback" {
				f := newOpsFixture(t, "")
				tm, by, name = f.tm, holdOwnerPlanned+f.ref.RunID, gatePod("dc2")
				tm.cfg.SidecarFence = gateTiming
				tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: name}
				f.tgt.sro = false
				f.hold(false)
				f.fenced()
				release = func() bool { return releaseRollback(t, f).Unfenced }
			} else {
				topology, uc, a, b := handoffTM(t)
				tm, by, name = topology, holdOwnerHandoff, b.hostname
				a.readOnly, a.superReadOnly = true, true
				db := &grantProbeDB{mockMySQL: b, uuid: opsUUIDB}
				tm.sites[1].mysql = db
				opts := uc.withHandoffHooks(HandoffOptions{}, "dc1", "dc2")
				opts.SourceFenced()
				release = func() bool {
					return !tm.failover.writableBesideSource(t.Context(), db, "dc2", opts).blocked()
				}
			}
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
			listClearPods(tm, ListedPod{Site: "dc2", Name: name})
			tm.noteWriteGrantLocked("dc2", name, by, tm.clock.Now())
			store := &grantRecoveryStore{}
			tm.SetFailoverStateRecorder(store)
			if err := tm.flushLastWriter(t.Context()); err != nil {
				t.Fatal(err)
			}
			store.patch = func(LastWriterWrite) error { return errors.New("ambiguous grant removal") }
			if release() || tm.pendingGrantSite("") != "dc2" || !strings.Contains(store.raw, `"grants"`) {
				t.Fatal("source released before the grant removal was durable")
			}
			store.patch = nil
			if !release() || tm.pendingGrantSite("") != "" || strings.Contains(store.raw, `"grants"`) {
				t.Fatalf("verified target and successful CAS did not unblock %s: %s", op, store.raw)
			}
		})
	}
}

func TestGrantProofNoPrimary(t *testing.T) {
	for _, mode := range []string{"denied", "failed", "lost leadership", "previous", "early expiry with writable read"} {
		t.Run(mode, func(t *testing.T) {
			tm, a, b, clk := grantProofFixture(t)
			pollN(tm, 3)
			a.readOnly, a.superReadOnly = true, true
			raw := strings.Replace(grantGolden, `"pod":"a"`, `"pod":"`+a.hostname+`"`, 1)
			raw = strings.Replace(raw, `"pod":"b"`, `"pod":"`+b.hostname+`"`, 1)
			const old = "mysql-dc2-old"
			if mode == "previous" {
				raw = strings.Replace(raw, `"by":`, `"previousPods":["`+old+`"],"by":`, 1)
			}
			if mode == "early expiry with writable read" {
				raw = strings.Replace(raw, b.hostname, old, 1)
				tm.publishReleaseProbe("dc2", mysql.IdentityProbe{Hostname: old}, true, clk.Now())
			}
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
			store := &grantRecoveryStore{raw: raw}
			tm.SetFailoverStateRecorder(store)
			tm.SetGrantPodListForSim("u", []ListedPod{{Site: "dc2", Name: b.hostname}})
			if mode == "denied" {
				store.patch = func(LastWriterWrite) error { return errConfirmPodGoneWithdrawn }
			}
			leadershipBack := clk.Now().Add(81 * time.Second)
			tm.SetLeadershipHeldSince(func() time.Time {
				if mode == "lost leadership" && clk.Now().Before(leadershipBack) {
					return time.Time{}
				}
				return clk.Now()
			})
			if mode == "failed" {
				podReport{site: "dc2", pod: old, state: sidecar.FenceStateFailed}.ask(tm)
			}
			for i := range 200 {
				clk.Advance(time.Second)
				if i == 80 {
					store.patch = nil
					if mode == "failed" {
						tm.noteEndedLocked("dc2", old, endedConfirmed, clk.Now())
					}
				}
				if i >= 80 || mode == "failed" {
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				}
				pollN(tm, 1)
				if mockWritable(b) || i < 80 && mockWritable(a) {
					t.Fatalf("unsafe release at poll %d", i)
				}
				if mockWritable(a) {
					return
				}
			}
			t.Fatalf("proof never discharged: %+v, %s", tm.releaseCheck("dc1", time.Time{}), store.raw)
		})
	}
}

// The grant proof only covers the granted pod. An answer sent before the
// hold can still undo an early fence, and its sibling has a separate clear obligation.
func TestGrantRetirementNamedAnswers(t *testing.T) {
	tm, a, b, clk := newGateTopologyManager(t)
	b.superReadOnly = true
	tm.sites[0].mysql = &grantProbeDB{mockMySQL: a, uuid: opsUUIDA}
	tm.sites[1].mysql = &grantProbeDB{mockMySQL: b, uuid: opsUUIDB}
	const sibling = "mysql-dc2-sibling"
	nameClearPod(t, tm, "dc2", sibling, nil)
	nameClearPod(t, tm, "dc2", b.hostname, nil)
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
	store := &grantRecoveryStore{}
	tm.SetFailoverStateRecorder(store)
	pollN(tm, 1)
	hold := tm.fence.holds["dc2"]
	if hold == nil {
		t.Fatal("no evidence hold")
	}
	answer := tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: b.hostname, Protocol: sidecar.FenceProtocol,
		DemoteToken: hold.token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
	if _, ok := answer.DemotionOf("dc2"); !ok {
		t.Fatal("granted site not demoted")
	}
	tm.driveProofs(t.Context())
	if tm.pendingGrantSite("") != "dc2" || tm.fence.holds["dc2"] != hold || !strings.Contains(store.raw, `"grants"`) {
		t.Fatal("early token retired the grant while its named clear could still land")
	}
	clk.Advance(tm.maxSafetyNetClearBound())
	tm.driveProofs(t.Context()) // renew publication at the clear deadline
	clk.Advance(time.Second)
	tm.driveProofs(t.Context())
	if tm.pendingGrantSite("") != "" || strings.Contains(store.raw, `"grants"`) {
		t.Fatal("post-deadline pinned proof failed to retire just the grant")
	}
	if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
		t.Fatal("a single pod's proof covered its sibling")
	}
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: sibling, ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
	if pending := tm.safetyNetClearsPending("dc1"); len(pending) != 0 {
		t.Fatalf("both pods proven, still pending %v", pending)
	}
}

// A sidecar can prove its own grant even if SQL now reaches a replacement.
// The grant CAS gives no other writer permission to lift its fence.
func TestGrantRetirementLaterToken(t *testing.T) {
	tm, a, b, clk := newGateTopologyManager(t)
	nameClearPod(t, tm, "dc2", b.hostname, nil)
	tm.sites[0].mysql = &grantProbeDB{mockMySQL: a, uuid: opsUUIDA}
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
	tm.SetFailoverStateRecorder(&grantRecoveryStore{})
	pollN(tm, 1)
	hold := tm.fence.holds["dc2"]
	if hold == nil {
		t.Fatal("no evidence hold")
	}
	tm.sites[1].mysql = &mockMySQL{hostname: "mysql-dc2-other", readOnly: true, superReadOnly: true}
	clk.Advance(tm.maxSafetyNetClearBound())
	tm.driveProofs(t.Context())
	clk.Advance(10 * time.Second)
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: b.hostname, Protocol: sidecar.FenceProtocol,
		DemoteToken: hold.token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
	tm.driveProofs(t.Context())
	if tm.pendingGrantSite("") != "" || !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
		t.Fatal("late token should settle only the grant, leaving the release proof outstanding")
	}
}

// The grant and a standing writable pin share one publication. The
// latter still needs a full site verdict after the granted pod vanishes.
func TestGrantStandingWriter(t *testing.T) {
	tm, _, replacement, clk := grantProofFixture(t)
	pollN(tm, 3)
	const old = "mysql-dc2-old"
	tm.noteWriteGrantLocked("dc2", old, holdOwnerHandoff, clk.Now())
	tm.publishReleaseProbe("dc2", mysql.IdentityProbe{Hostname: old}, true, clk.Now())
	store := &grantRecoveryStore{}
	tm.SetFailoverStateRecorder(store)
	pollN(tm, 1)
	hold := tm.fence.holds["dc2"]
	if hold == nil || !hold.evidence || hold.owner != "" {
		t.Fatal("missing grant demotion")
	}
	report := func() {
		for _, name := range []string{old, replacement.hostname} {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: name, Protocol: sidecar.FenceProtocol,
				DemoteToken: hold.token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
		}
	}
	clk.Advance(gateRtt + time.Second)
	report()
	pollN(tm, 1)
	if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") || tm.fence.holds["dc2"] != hold || tm.pendingGrantSite("") != "dc2" {
		t.Fatal("pod tokens without a witness settled the site or dropped its evidence hold")
	}
	clk.Advance(2 * time.Minute)
	report()
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
	pollN(tm, 1)
	if slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") || tm.heldSite("dc2") || tm.pendingGrantSite("") != "" || strings.Contains(store.raw, `"grants"`) {
		t.Fatalf("witnessed site proof did not unblock grant retirement: %s", store.raw)
	}
}

func TestGrantHandoverReleaseProof(t *testing.T) {
	for _, mode := range []string{"foreign", "unreadable", "spec edit"} {
		t.Run(mode, func(t *testing.T) {
			prev, _, b, clk := newGateTopologyManager(t)
			nameClearPod(t, prev, "dc2", b.hostname, nil)
			prev.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
			prev.beginEvidenceHoldLocked("dc2", clk.Now())
			old := prev.fence.holds["dc2"]
			prev.publishDemotion([]string{"dc2"}, "dc1")
			member := prev.fence.intent.member("dc2")
			member.proof = &fenceProof{proven: true, mysqldGone: true}
			clk.Advance(prev.maxSafetyNetClearBound() + time.Second)
			prev.noteReleaseProofLocked("dc2", clk.Now(), true)
			prev.fence.writer.foreign = mode != "spec edit"
			tm, _, _, now := newGateTopologyManager(t)
			now.Set(clk.Now().Add(time.Second))
			raw := strings.Replace(grantGolden, `"pod":"b"`, `"pod":"`+b.hostname+`"`, 1)
			if mode == "unreadable" {
				raw = "{"
			}
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, writerRecord(1, "dc1", now.Now()))
			tm.takeFenceGate(prev)
			pending := slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2")
			if mode == "spec edit" {
				if !pending || tm.fence.holds["dc2"] != old || tm.fence.releaseProofs["dc2"].provenAt.IsZero() {
					t.Error("local handover lost the grant, independent site proof or publication")
				}
				return
			}
			if m := tm.fence.intent.member("dc2"); m == nil || m.token == old.token || m.proof != nil {
				t.Error("an emergency member retained the earlier proof")
			}
			if !pending {
				t.Error("stale site proof covered the newly restored grant")
			}
			if h := tm.fence.holds["dc2"]; h != nil && h.token == old.token {
				t.Error("a fence learned before the foreign grant can still prove it")
			}
		})
	}
}

func TestGrantReleaseDirectProbes(t *testing.T) {
	for _, mode := range []string{"writable resume", "rollback", "retirement UUID disagreement"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, b, clk := newGateTopologyManager(t)
			nameClearPod(t, tm, "dc2", b.hostname, nil)
			clk.Advance(tm.maxSafetyNetClearBound() + time.Second)
			b.readOnly, b.superReadOnly = false, false
			tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
			switch mode {
			case "writable resume":
				if ok, err := tm.bindWritableResume(t.Context(), PlannedRunRef{Target: "dc2"}, mysql.CheckerSession(b)); err != nil || !ok {
					t.Fatalf("resume failed: %v %v", ok, err)
				}
			case "rollback":
				if err := tm.targetGrantSettled(t.Context(), tm.getSite("dc2")); err == nil {
					t.Fatal("writable target allowed rollback")
				}
			case "retirement UUID disagreement":
				pin := &grantProbeDB{mockMySQL: b, uuid: opsUUIDB}
				tm.sites[1].mysql = &grantProbeDB{mockMySQL: b, uuid: opsUUIDA, pin: pin}
				if _, _, ok := tm.verifyGrantServer(t.Context(), "dc2", b.hostname, false, false); ok {
					t.Fatal("mismatching UUID accepted")
				}
			}
			// A fenced member excuses stale evidence only. Its new direct
			// probe has to be visible even if the operation itself refused.
			got := tm.releaseCheck("dc1", clk.Now(), "dc2")
			if !slices.Equal(got.Writable, []string{"dc2"}) || !slices.Contains(got.PendingClears, "dc2") || tm.fence.releaseProofs["dc2"].pods[b.hostname].until.IsZero() {
				t.Fatalf("writable probe lost or discharged an answer: %+v", got)
			}
			clk.Advance(time.Second)
			b.readOnly, b.superReadOnly = true, true
			if err := tm.targetGrantSettled(t.Context(), tm.getSite("dc2")); err != nil {
				t.Fatal(err)
			}
			if r := tm.fence.releaseProofs["dc2"].pods[b.hostname]; r.writable || !r.until.IsZero() {
				t.Fatalf("matching read-only probe left %+v", r)
			}
		})
	}
}

func TestGrantReleaseVoidedEnd(t *testing.T) {
	tm, _, b, clk := newGateTopologyManager(t)
	nameClearPod(t, tm, "dc2", b.hostname, nil)
	tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
	clk.Advance(tm.maxSafetyNetClearBound() + time.Second)
	tm.noteEndedLocked("dc2", b.hostname, endedTerminated, clk.Now())
	tm.expireWritersLocked(clk.Now())
	tm.noteReleaseProofLocked("dc2", time.Time{}, true)
	if tm.pendingGrantSite("") != "" || len(tm.safetyNetClearsPending("dc1")) != 0 {
		t.Fatal("end did not exclude both")
	}
	tm.voidEndedLocked("dc2", b.hostname, "the pod answered")
	if tm.pendingGrantSite("") != "dc2" || !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
		t.Fatal("voided end did not reopen both obligations")
	}
}
