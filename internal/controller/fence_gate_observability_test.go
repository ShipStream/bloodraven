package controller

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// What an operator sees of the fence gate: the Warning Event of a legacy
// promotion (D5) and the pod-proof readiness gauge with its one-time INFO
// line (plans/final.md §4.3c, §4.4.4).

// A promotion the gate allowed on the legacy path reaches the runner as a
// snapshot record, and the runner emits one FailoverLegacyOldPrimaryUnproven
// Warning Event per grant, naming both sites and the path.
func TestRunner_LegacyPromotionEmitsUnprovenWarningEvent(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	tm.cfg.Name = "legacy-event"
	tm.cfg.LegacyPossible = true
	fg := newTestFG()
	recorder := record.NewFakeRecorder(10)
	runner := &TopologyManagerRunner{logger: testLogger(), recorder: recorder, managers: make(map[types.NamespacedName]*managedTopology)}
	runner.SetManagerForTest(types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}, tm)

	loseOldPrimary(t, tm, site0, clk)
	// Nothing is promoted yet, so no legacy Event (the wait has its own).
	runner.emitKeyringPromotionEvents(fg, tm.buildSnapshot(nil))
	if events := legacyEvents(drainEvents(recorder)); len(events) != 0 {
		t.Fatalf("legacy events before any legacy promotion = %q, want none", events)
	}
	for i := 0; i < 60 && !promoted(site1); i++ {
		pollFor(tm, clk, time.Second)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	}
	if !promoted(site1) {
		t.Fatal("dc2 never promoted on the legacy deadline")
	}

	snap := tm.buildSnapshot(nil)
	runner.emitKeyringPromotionEvents(fg, snap)
	runner.emitKeyringPromotionEvents(fg, snap)
	events := legacyEvents(drainEvents(recorder))
	if len(events) != 1 {
		t.Fatalf("events = %q, want exactly one legacy promotion Event", events)
	}
	for _, want := range []string{
		"Warning FailoverLegacyOldPrimaryUnproven",
		"emergency failover from dc1 promoted dc2 without a lease proof",
		"(deadline)",
		"check that dc1 is not writable",
	} {
		if !strings.Contains(events[0], want) {
			t.Errorf("event %q lacks %q", events[0], want)
		}
	}

	// The next legacy grant is a new record and a new Event.
	next := *snap.LegacyFenceGrant
	next.Seq++
	next.Path = legacyPathEarly
	runner.emitKeyringPromotionEvents(fg, TopologySnapshot{LegacyFenceGrant: &next})
	if events := legacyEvents(drainEvents(recorder)); len(events) != 1 || !strings.Contains(events[0], "(early)") {
		t.Fatalf("events after the next legacy grant = %q, want one on the early path", events)
	}
}

// legacyEvents keeps the FailoverLegacyOldPrimaryUnproven Events.
func legacyEvents(events []string) []string {
	var out []string
	for _, e := range events {
		if strings.Contains(e, "FailoverLegacyOldPrimaryUnproven") {
			out = append(out, e)
		}
	}
	return out
}

// bloodraven_fence_gate_pod_proof_armed is 0 on a cold gate until a witness
// sidecar bounds the active site's unheard pods, then 1, with one INFO line
// per gate; it is 0 again, and bloodraven_fence_gate_legacy_primary 1, while
// a legacy sidecar is possible; and it stays 0 with no witness.
func TestFenceGate_PodProofArmedGaugeAndOneTimeLog(t *testing.T) {
	const armedMsg = "fence gate pod proof armed"
	t.Run("cold gate arms once a witness vouches", func(t *testing.T) {
		tm, _, _, clk := newGateTopologyManager(t)
		tm.cfg.Name = "armed-gauge"
		var logs bytes.Buffer
		tm.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		// A gate created now: right after an operator start.
		start := clk.Now()
		tm.fence.createdAt = start
		armed := metrics.FenceGatePodProofArmed.WithLabelValues(tm.metricsGroup())
		legacy := metrics.FenceGateLegacyPrimary.WithLabelValues(tm.metricsGroup())

		pollN(tm, 2)
		tm.mu.RLock()
		active := tm.activeSiteLocked()
		tm.mu.RUnlock()
		if got := active; got != "dc1" {
			t.Fatalf("active site %q, want dc1", got)
		}
		var armedAt time.Duration
		for clk.Now().Sub(start) < 90*time.Second {
			clk.Advance(time.Second)
			sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			pollN(tm, 1)
			if promtestutil.ToFloat64(armed) == 1 {
				armedAt = clk.Now().Sub(start)
				break
			}
		}
		if armedAt == 0 {
			t.Fatal("the pod proof never armed with a witness reporting every second")
		}
		// No pod the gate never heard can have lost its lease before the
		// gate start plus the request timeout and the lease.
		if min := gateRtt + gateLease; armedAt < min {
			t.Fatalf("armed %s after the gate start, before its earliest bound %s", armedAt, min)
		}
		if got := promtestutil.ToFloat64(legacy); got != 0 {
			t.Errorf("legacy primary gauge %v with no legacy sidecar possible, want 0", got)
		}
		for i := 0; i < 20; i++ {
			clk.Advance(time.Second)
			sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			pollN(tm, 1)
		}
		if got := promtestutil.ToFloat64(armed); got != 1 {
			t.Errorf("pod proof gauge %v after it armed, want 1", got)
		}
		if n := strings.Count(logs.String(), `"msg":"`+armedMsg+`"`); n != 1 {
			t.Fatalf("%q logged %d times, want once:\n%s", armedMsg, n, logs.String())
		}
		for _, line := range strings.Split(logs.String(), "\n") {
			if !strings.Contains(line, armedMsg) {
				continue
			}
			if !strings.Contains(line, `"witness":"dc2"`) || !strings.Contains(line, `"coverageSince":"`+start.Format(time.RFC3339)) {
				t.Errorf("armed line lacks witness=dc2 or coverageSince=%s: %s", start.Format(time.RFC3339), line)
			}
		}

		// A legacy sidecar becomes possible: the pod proof is off.
		tm.cfg.LegacyPossible = true
		clk.Advance(time.Second)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		pollN(tm, 1)
		if got := promtestutil.ToFloat64(armed); got != 0 {
			t.Errorf("pod proof gauge %v while a legacy sidecar is possible, want 0", got)
		}
		if got := promtestutil.ToFloat64(legacy); got != 1 {
			t.Errorf("legacy primary gauge %v while a legacy sidecar is possible, want 1", got)
		}
		if n := strings.Count(logs.String(), `"msg":"`+armedMsg+`"`); n != 1 {
			t.Errorf("%q logged %d times after the legacy flip, want still once", armedMsg, n)
		}
	})

	t.Run("no witness never arms", func(t *testing.T) {
		tm, _, _, clk := newGateTopologyManager(t)
		tm.cfg.Name = "armed-gauge-no-witness"
		var logs bytes.Buffer
		tm.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		tm.fence.createdAt = clk.Now()
		armed := metrics.FenceGatePodProofArmed.WithLabelValues(tm.metricsGroup())
		pollN(tm, 2)
		for i := 0; i < 120; i++ {
			clk.Advance(time.Second)
			pollN(tm, 1)
		}
		if got := promtestutil.ToFloat64(armed); got != 0 {
			t.Errorf("pod proof gauge %v with no witness sidecar heard, want 0", got)
		}
		if strings.Contains(logs.String(), armedMsg) {
			t.Errorf("%q logged with no witness:\n%s", armedMsg, logs.String())
		}
	})
}
