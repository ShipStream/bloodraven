package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func releaseRollback(t *testing.T, f *opsFixture) RollbackResult {
	t.Helper()
	pf := opsRun(v1beta1.PlannedFailoverPhaseRollingBack)
	pf.SourceSite, pf.TargetSite = f.ref.Source, f.ref.Target
	pf.Rollback = &v1beta1.PlannedFailoverRollbackRecord{Reason: v1beta1.PlannedFailoverReasonLagTimeout, IntentTime: metav1.NewTime(f.clk.Now())}
	res, err := f.topo.Rollback(context.Background(), f.ref, pf)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Fail catch-up on dc3. The abort reads dc3 directly, so a pending
// clear on the third site has to be caught by the release hook.
func releaseHandoff(t *testing.T, tm *TopologyManager, grant string) (bool, string) {
	t.Helper()
	var logs bytes.Buffer
	fc := NewFailoverController(slog.New(slog.NewTextHandler(&logs, nil)))
	src, cand := handoffServers()
	src.afterFence = handoffUUID + ":1-101"
	opts := HandoffOptions{SourceSite: grant, CatchUp: 10 * time.Millisecond, PollInterval: time.Millisecond,
		ReleaseCheck: func() ReleaseBlockers { return tm.releaseCheck(grant, time.Time{}) }}
	_, err := fc.ExecuteHandoff(context.Background(), cand.Checker(), src, "dc3", opts)
	if err == nil || !strings.Contains(err.Error(), "did not reach the fenced source") {
		t.Fatalf("expected catch-up abort, got %v", err)
	}
	return !src.IsReadOnlyVal(), logs.String()
}

func releaseEmergency(t *testing.T, tm *TopologyManager, grant string, fenced ...string) (bool, string) {
	t.Helper()
	var logs bytes.Buffer
	fc := NewFailoverControllerWithClock(slog.New(slog.NewTextHandler(&logs, nil)), tm.clock)
	src := &mockMySQL{readOnly: true, superReadOnly: true, hostname: gatePod(grant)}
	m := &fencedOldPrimary{OldPrimary: OldPrimary{Site: grant, Checker: src}, wasWritable: true, fenced: true,
		id: sessionIdentity{probe: mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: src.hostname}, identified: true, sroKnown: true}}
	opts := FailoverOptions{ReleaseCheck: tm.releaseCheck}
	cause := errors.New("refused")
	err := fc.releaseMember(context.Background(), "dc3", m, nil, cause, opts, fenced)
	if (err == cause) != mockWritable(src) {
		t.Fatalf("release=%t err=%v", mockWritable(src), err)
	}
	return mockWritable(src), logs.String()
}

// Pick the identity, flags or plain read path for dc2. Hold dc3's
// response until dc2 has answered, then land the clear during the wait.
type releaseProbe struct {
	mysql.Checker
	afterRead func()
}

func (p releaseProbe) CheckReadOnly(ctx context.Context) (bool, error) {
	ro, err := p.Checker.CheckReadOnly(ctx)
	p.afterRead()
	return ro, err
}

type releaseFlagsProbe struct{ releaseProbe }

func (p releaseFlagsProbe) CheckReadOnlyFlags(ctx context.Context) (bool, bool, error) {
	ro, err := p.CheckReadOnly(ctx)
	return ro, ro, err
}

type releaseIdentityProbe struct{ releaseProbe }

func (p releaseIdentityProbe) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	ro, err := p.CheckReadOnly(ctx)
	return mysql.IdentityProbe{Hostname: gatePod("dc2"), ReadOnly: ro, SuperReadOnly: ro}, err
}

func TestReleaseProof_StraddlingProbe(t *testing.T) {
	for _, path := range []string{"identity", "flags", "readOnly"} {
		t.Run(path, func(t *testing.T) {
			tm, db, clk := newGateTopologyManagerN(t, 3)
			answerReassertPeer(t, tm, "armed")
			clk.Advance(18 * time.Second)
			read := make(chan struct{})
			probe := releaseProbe{Checker: db[1], afterRead: sync.OnceFunc(func() { close(read) })}
			switch path {
			case "identity":
				tm.sites[1].mysql = releaseIdentityProbe{probe}
			case "flags":
				tm.sites[1].mysql = releaseFlagsProbe{probe}
			default:
				tm.sites[1].mysql = probe
			}
			db[2].setError(context.DeadlineExceeded)
			tm.sites[2].mysql = releaseProbe{Checker: db[2], afterRead: sync.OnceFunc(func() {
				<-read
				clk.Advance(time.Second)
				db[1].setReadOnly(false)
				clk.Advance(4 * time.Second)
			})}
			pollN(tm, 1)
			if !tm.sites[1].lastSeen.Equal(clk.Now()) || !mockWritable(db[1]) {
				t.Fatal("setup: wrong poll end or clear not applied")
			}
			if released, _ := releaseHandoff(t, tm, "dc1"); released {
				t.Fatal("released dc1 beside writable dc2 using its +18s read stamped at +23s")
			}
			db[1].setError(context.DeadlineExceeded)
			pollN(tm, 1)
			if released, _ := releaseHandoff(t, tm, "dc1"); released {
				t.Fatal("a failed probe satisfied the deadline")
			}
			db[1].setError(nil)
			db[1].setReadOnly(true)
			pollN(tm, 1)
			if path != "identity" {
				if released, _ := releaseHandoff(t, tm, "dc1"); released {
					t.Fatal("a probe without pod identity discharged the addressed answer")
				}
				tm.sites[1].mysql = db[1]
				pollN(tm, 1)
			}
			if released, log := releaseHandoff(t, tm, "dc1"); !released {
				t.Fatalf("still held after fresh probe: %s", log)
			}
		})
	}
}

func TestReleaseProof_CoherentPoll(t *testing.T) {
	for _, path := range []string{"rollback", "handoff"} {
		t.Run(path, func(t *testing.T) {
			f := newOpsFixture(t, "")
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			f.tm.sites[0].state = state.StateReadOnly
			answerReassertPeer(t, f.tm, "armed")
			f.clk.Advance(f.tm.deferredSafetyNetClearBound())
			// Publish the first post-deadline result at the old boundary
			// between sampling writable sites and checking freshness.
			fired := false
			polled := make(chan struct{})
			f.tm.afterReleaseReadForTest = func() {
				fired = true
				gap := f.tm.mu.TryLock()
				if gap {
					f.tm.mu.Unlock()
				}
				go func() {
					defer close(polled)
					f.tgt.mu.Lock()
					f.tgt.ro, f.tgt.sro = false, false
					f.tgt.mu.Unlock()
					pollN(f.tm, 1)
				}()
				// On the old split read force the whole poll into the gap.
				// On a coherent read the poll can only commit afterwards.
				if gap {
					<-polled
				}
			}
			var released bool
			if path == "rollback" {
				res := releaseRollback(t, f)
				released = res.Unfenced
			} else {
				released, _ = releaseHandoff(t, f.tm, "dc1")
			}
			if !fired {
				t.Fatal("release never reached the evidence check")
			}
			<-polled
			if !slices.Contains(f.tm.writableElsewhere("dc1"), "dc2") {
				t.Fatal("setup: poll did not publish writable dc2")
			}
			if released {
				t.Fatal("release combined old read-only observation with new writable probe's timestamp")
			}
		})
	}
}

func TestReleaseProof_RollbackCrossesRestartFloor(t *testing.T) {
	f := newOpsFixture(t, state.SiteRoleReadOnly)
	f.hold(false)
	f.fenced()
	f.tgt.repl = nil
	f.tm.fence.createdAt = f.clk.Now()
	f.clk.Advance(18 * time.Second)
	fired := false
	SetSimHooksForSim(f.topo, SimHooks{Yield: func(point string) {
		if point == YieldPeerProbeForSim && !fired {
			fired = true
			f.third.ro, f.third.sro = false, false
			f.clk.Advance(5 * time.Second)
		}
	}})
	res := releaseRollback(t, f)
	if !fired || res.Unfenced || !f.src.ro || res.Outcome != "" {
		t.Fatalf("rollback crossed floor on stale peer proof: %+v", res)
	}
	if res = releaseRollback(t, f); res.Outcome != v1beta1.PlannedFailoverOutcomeSourceLeftFenced || !f.src.ro {
		t.Fatalf("next pass ignored writable reader: %+v", res)
	}
}

func TestReleaseProof_EmergencyCrossesRestartFloor(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.createdAt = clk.Now()
	clk.Advance(18 * time.Second)
	tm.failover.SetCatchUpSleepForSim(func(context.Context, time.Duration) error { clk.Advance(6 * time.Second); return nil })
	src, cand := catchUpOldPrimary(false), catchUpCandidate(catchUpBehind)
	opts := catchUpOpts()
	opts.CatchUp = 5 * time.Second
	opts.ReleaseCheck = tm.releaseCheck
	_, err := tm.failover.ExecuteWithOptions(context.Background(), cand.Checker(), src.Checker(), "dc2", opts)
	if clk.Now().Before(tm.safetyNetClearFloor()) {
		t.Fatal("setup: catch-up never crossed the floor")
	}
	requireRefusal(t, err, OldPrimaryNotReleased)
	if !src.State().ReadOnly {
		t.Fatal("released a member on pre-floor proof")
	}
}

func TestReleaseProof_RestartFloor(t *testing.T) {
	for _, phase := range []string{"before", "pre-floor probe", "fresh probe", "never reached"} {
		for _, path := range []string{"handoff", "rollback", "emergency"} {
			t.Run(path+"/"+phase, func(t *testing.T) {
				f := newOpsFixture(t, state.SiteRoleReadOnly)
				f.hold(false)
				f.fenced()
				f.tgt.repl = nil
				f.tm.fence.createdAt = f.clk.Now()
				f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: gatePod("dc2")}
				listClearPods(f.tm, ListedPod{Site: "dc2", Name: gatePod("dc2")})
				f.third.down = true // never named, no successful probe
				if phase == "pre-floor probe" || phase == "fresh probe" {
					pollN(f.tm, 1)
				}
				if phase != "before" {
					f.clk.Advance(f.tm.deferredSafetyNetClearBound())
				}
				if phase == "fresh probe" {
					pollN(f.tm, 1)
				}
				want := phase == "fresh probe" || phase == "never reached"
				var released bool
				switch path {
				case "handoff":
					released, _ = releaseHandoff(t, f.tm, "dc1")
				case "rollback":
					// The rollback itself takes a fresh read of dc2.
					want = phase != "before"
					released = releaseRollback(t, f).Unfenced
				case "emergency":
					released, _ = releaseEmergency(t, f.tm, "dc1", "dc1")
				}
				if released != want {
					t.Fatalf("release=%t want %t", released, want)
				}
			})
		}
	}
}

func TestReleaseProof_HandoverRetainsProbe(t *testing.T) {
	prev, _, _, clk := newGateTopologyManager(t)
	answerReassertPeer(t, prev, "armed")
	clk.Advance(prev.deferredSafetyNetClearBound())
	pollN(prev, 1)
	next, _, peer, nextClk := newGateTopologyManager(t)
	nextClk.Set(clk.Now())
	next.inheritFenceGate(prev)
	loseSite(peer)
	pollN(next, 1)
	if pending := prev.safetyNetClearsPending("dc1"); len(pending) != 0 {
		t.Fatalf("handover lost fresh probe, still pending: %v", pending)
	}
}

func TestReleaseProof_HandoverRetainsWritableResult(t *testing.T) {
	prev, _, peer, clk := newGateTopologyManager(t)
	answerReassertPeer(t, prev, "armed")
	clk.Advance(prev.deferredSafetyNetClearBound())
	peer.hostname = "" // no pod evidence to mask the loss of a probe
	peer.setReadOnly(false)
	pollN(prev, 1)
	next, _, down, nextClk := newGateTopologyManager(t)
	nextClk.Set(clk.Now())
	next.inheritFenceGate(prev)
	loseSite(down)
	pollN(next, 1)
	if released, _ := releaseHandoff(t, prev, "dc1"); released || !slices.Contains(prev.writableElsewhere("dc1"), "dc2") {
		t.Fatal("handover separated a fresh probe from its writable answer")
	}
}

func TestReleaseProof_DeadNamedSite(t *testing.T) {
	for _, proven := range []bool{false, true} {
		t.Run(map[bool]string{true: "witnessed", false: "unproven"}[proven], func(t *testing.T) {
			tm, db, clk := newGateTopologyManagerN(t, 3)
			pollN(tm, 3)
			if a := startupAsk(tm, "dc1", gatePod("dc1")); a.ActiveSite != "dc1" {
				t.Fatalf("setup: %+v", a)
			}
			loseSite(db[0])
			for range 50 {
				clk.Advance(2 * time.Second)
				if proven {
					sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				}
				pollN(tm, 1)
			}
			if mockWritable(db[1]) != proven {
				t.Fatalf("setup: dc2 writable=%t want %t", mockWritable(db[1]), proven)
			}
			// The successor handles dc2 -> dc3 with dc1 still down.
			f := newOpsFixture(t, state.SiteRoleReadOnly)
			f.clk.Set(clk.Now())
			f.tm.sites[0].name, f.tm.sites[1].name, f.tm.sites[2].name = "dc2", "dc3", "dc1"
			f.ref.Source, f.ref.Target = "dc2", "dc3"
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			f.third.down = true
			f.tm.inheritFenceGate(tm)
			for _, path := range []string{"handoff", "emergency", "rollback"} {
				var released bool
				switch path {
				case "handoff":
					released, _ = releaseHandoff(t, f.tm, "dc2")
				case "emergency":
					released, _ = releaseEmergency(t, f.tm, "dc2", "dc2")
				case "rollback":
					released = releaseRollback(t, f).Unfenced
				}
				if released != proven {
					t.Errorf("%s release=%t want %t with dead dc1", path, released, proven)
				}
			}
		})
	}
}

func TestReleaseProof_FencedMemberNowWritable(t *testing.T) {
	tm, _, peer, clk := newGateTopologyManager(t)
	answerReassertPeer(t, tm, "armed")
	clk.Advance(tm.deferredSafetyNetClearBound())
	peer.setReadOnly(false)
	pollN(tm, 1)
	if released, _ := releaseEmergency(t, tm, "dc1", "dc1", "dc2"); released {
		t.Fatal("fencedSites hid the post-clear writable probe")
	}
}

func TestReleaseProof_WarningReasons(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	answerReassertPeer(t, tm, "armed")
	hand, handLog := releaseHandoff(t, tm, "dc1")
	emergency, emergencyLog := releaseEmergency(t, tm, "dc1", "dc1", "dc2")
	for _, log := range []string{handLog, emergencyLog} {
		if hand || emergency || !strings.Contains(log, "pendingClears=dc2") || !strings.Contains(log, `sites=""`) {
			t.Errorf("pending clear reported as a writable site: %s", log)
		}
	}
}

func TestReleaseProof_ResumedFencingWaitsWhileWritable(t *testing.T) {
	f := newOpsFixture(t, "")
	f.hold(false)
	f.tm.fence.createdAt = f.clk.Now()
	proof, err := f.topo.Fence(context.Background(), f.ref, opsUUIDA)
	if err != nil || proof.Kind != FenceRetry || proof.Sent || f.src.ro || len(f.src.statements()) != 0 {
		t.Fatalf("cold resume sent a new fence: proof=%+v err=%v statements=%v", proof, err, f.src.statements())
	}
	f.clk.Advance(f.tm.deferredSafetyNetClearBound())
	if proof, err = f.topo.Fence(context.Background(), f.ref, opsUUIDA); err != nil || proof.Kind != FenceApplied || !f.src.sro {
		t.Fatalf("after settlement: %+v err=%v", proof, err)
	}
}

func TestReleaseProof_OrderedUpdateWaitsBeforeStarting(t *testing.T) {
	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	h.tm.fence.createdAt = h.clk.Now()
	h.tm.SetSpecDriftSites([]string{"primary"})
	var log bytes.Buffer
	h.tm.logger = slog.New(slog.NewTextHandler(&log, nil))
	started := false
	for range 3 {
		started = h.tm.startUpdate(context.Background()) || started
		h.tm.joinWork()
	}
	if started || h.probes("follower-a") != 0 || strings.Contains(log.String(), "starting ordered update") ||
		strings.Count(log.String(), "ordered update deferred: safety-net clears may still land after operator start") != 1 || !strings.Contains(log.String(), h.tm.safetyNetClearFloor().Format(time.RFC3339Nano)) {
		t.Fatalf("started=%t probes=%d, want one deferral and no attempt: %s", started, h.probes("follower-a"), log.String())
	}
	h.clk.Advance(h.tm.deferredSafetyNetClearBound())
	if !h.tm.startUpdate(context.Background()) {
		t.Fatal("did not start after floor")
	}
	h.tm.joinWork()
}

// Only a site-wide proof, or the end of the addressed pod, can stand
// in for a poll once the previously named peer has disappeared.
func TestReleaseProof_DeadSiteEvidence(t *testing.T) {
	for _, kind := range []string{"demoted", "terminated", "confirmed", "wrong pod", "old proof", "unproven legacy"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			answerReassertPeer(t, tm, "armed")
			settled := tm.peerClearsSettledAt("dc2")
			if kind != "old proof" {
				clk.Set(settled)
			}
			switch kind {
			case "demoted", "old proof", "unproven legacy":
				tm.publishDemotion([]string{"dc2"}, "dc1")
				if kind == "unproven legacy" {
					tm.fence.legacyInMemory = true
					clk.Advance(40 * time.Second)
					tm.publishDemotion([]string{"dc2"}, "dc1")
				} else {
					tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: gatePod("dc2"), Protocol: sidecar.FenceProtocol,
						DemoteToken: tokenOf(t, tm, "dc2"), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				}
				if p := tm.oldPrimaryFenceProof("dc2"); !p.proven {
					t.Fatalf("setup: no gate verdict: %+v", p)
				}
			case "terminated":
				tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: "dc2", Pod: gatePod("dc2"), Protocol: sidecar.FenceProtocol,
					Terminating: true, Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}},
					AuxRequest{Accepted: true, Listed: []ListedPod{{Site: "dc2", Name: gatePod("dc2"), Ending: true}}})
				if !tm.stoppedLocked("dc2", gatePod("dc2")) {
					t.Fatal("setup: termination did not end pod")
				}
			case "confirmed", "wrong pod":
				pod := gatePod("dc2")
				if kind == "wrong pod" {
					pod = "different"
				}
				tm.fence.mu.Lock()
				tm.noteEndedLocked("dc2", pod, endedConfirmed, clk.Now())
				tm.fence.mu.Unlock()
			}
			if clk.Now().Before(settled) {
				clk.Set(settled)
			}
			want := kind == "wrong pod" || kind == "old proof" || kind == "unproven legacy"
			if pending := tm.safetyNetClearsPending("dc1"); slices.Contains(pending, "dc2") != want {
				t.Fatalf("pending=%v want blocked=%t", pending, want)
			}
		})
	}
}
