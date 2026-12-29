package dst

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// scheduleGoldenBeforeSidecarRotationFaults is scheduleGolden without the
// long master key rotations (sidecarRotation, sidecarRotationHeal): every
// other fault stream included, so removing this one stream must give it
// back.
const scheduleGoldenBeforeSidecarRotationFaults = "050d647ccfd89af1dd9c8ea424ab1f516f557ffa25a89cb34ac9290529c4b6b2"

// The long rotations come from a PRNG stream of their own: with them taken
// out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_SidecarRotationFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	rotations, cutOff, heals := 0, 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		var start *Op
		for i, op := range tr.Ops {
			switch op.Kind {
			case OpSidecarRotation:
				rotations++
				start = &tr.Ops[i]
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.Site == "" || op.N < 1 || op.K < 0 || op.K > 1 {
					t.Fatalf("seed %d: sidecar rotation outside its shape: %s", seed, op)
				}
				if op.K == 0 && op.N > 5 {
					t.Fatalf("seed %d: a rotation without a partition runs %d polls, want at most 5", seed, op.N)
				}
				if op.K == 1 {
					cutOff++
				}
				continue
			case OpGhostBoot:
				// Drawn from a later stream of its own
				// (TestGenerateTrial_GhostBootsOnlyAdd).
				continue
			case OpSidecarRotationHeal:
				heals++
				if start == nil || start.K != 1 || op.Site != start.Site || op.At != start.At+start.N || op.At > tr.HealAt {
					t.Fatalf("seed %d: rotation heal %s does not end its rotation %v", seed, op, start)
				}
				continue
			}
			kept = append(kept, op)
		}
		tr.Ops = kept
		fmt.Fprint(h, unextended(tr).String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeSidecarRotationFaults {
		t.Fatalf("the sidecar rotation ops changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeSidecarRotationFaults)
	}
	if rotations < 300 || rotations > 500 || cutOff < rotations/3 || heals != cutOff {
		t.Fatalf("sidecar rotations over 2000 seeds: %d (%d cut off, %d heals); want about one trial in five, half of them cut off", rotations, cutOff, heals)
	}
}

func fencerOf(c *Cluster, site string) *simFencer { return &simFencer{c: c, site: site} }

// A read-only server that runs a rotation is not sent the fence, even by a
// required fence (the watchdog's): the SET would wait for the global read
// lock and stall the applier behind it. Once the rotation ends the same
// fence is raised.
func TestSidecarFence_DefersBehindARotationOnAReadOnlyServer(t *testing.T) {
	c := twoSiteCluster()
	c.SetCapture(true)
	if !c.StartHeldRotation("beta", 3) {
		t.Fatal("the rotation did not start")
	}
	if truthNamed(c.Truth(), "beta").SuperReadOnly {
		t.Fatal("the rotation did not lift super_read_only on the follower")
	}
	f := fencerOf(c, "beta")
	for _, mode := range []mysql.FenceMode{mysql.FencePrecautionary, mysql.FenceRequired} {
		out, err := f.FenceSuperReadOnly(context.Background(), mode)
		if err != nil || out.Kind != mysql.FenceDeferredRotation || out.Sent {
			t.Fatalf("%s fence during the rotation: %+v, %v; want deferred, nothing sent", mode, out, err)
		}
	}
	for p := 1; p <= 2; p++ {
		c.BeginPoll(p)
		c.Tick()
		if !c.byName["beta"].keyRotating {
			t.Fatalf("the rotation ended at p%d, want it held to p3", p)
		}
	}
	c.BeginPoll(3)
	c.Tick()
	out, err := f.FenceSuperReadOnly(context.Background(), mysql.FenceRequired)
	if err != nil || out.Kind != mysql.FenceRaised {
		t.Fatalf("fence after the rotation: %+v, %v; want raised", out, err)
	}
	if !truthNamed(c.Truth(), "beta").SuperReadOnly {
		t.Fatal("beta is not fenced after the rotation")
	}
	if v := c.Violations(); len(v) != 0 {
		t.Fatalf("violations: %v", v)
	}
	if got := len(eventsOfKind(c.Events(), EvSidecarFenceDeferred)); got != 2 {
		t.Fatalf("%d deferral events, want 2", got)
	}
}

// A writable server that runs a rotation is still sent the fence: its SET
// gives up at lock_wait_timeout, the outcome says so, and the server is
// left as it was for the watchdog to restart.
func TestSidecarFence_WritableRotatingServerTimesOut(t *testing.T) {
	c := twoSiteCluster()
	c.StartHeldRotation("alpha", 3)
	out, err := fencerOf(c, "alpha").FenceSuperReadOnly(context.Background(), mysql.FenceRequired)
	if err == nil || out.Kind != mysql.FenceTimedOutBehindRotation || !out.Sent || out.Fenced() {
		t.Fatalf("fence of a writable rotating server: %+v, %v; want timed out behind the rotation", out, err)
	}
	if truthNamed(c.Truth(), "alpha").ReadOnly {
		t.Fatal("the timed-out write changed the server")
	}
	if v := c.Violations(); len(v) != 0 {
		t.Fatalf("violations: %v", v)
	}
}

// The invariant bites: a fence write that reaches a read-only server while
// it rotates is the stall the decision exists to avoid.
func TestSidecarFence_WriteBehindRotationIsAViolation(t *testing.T) {
	c := twoSiteCluster()
	c.StartHeldRotation("beta", 3)
	if err := (simFenceSession{fencerOf(c, "beta")}).RaiseSuperReadOnly(context.Background()); err == nil {
		t.Fatal("the write behind the rotation succeeded")
	}
	v := c.Violations()
	if len(v) != 1 || v[0].Invariant != "FenceWriteBehindRotation" {
		t.Fatalf("violations: %v; want FenceWriteBehindRotation", v)
	}
}

// A crash ends the rotation it held.
func TestSidecarRotation_CrashEndsIt(t *testing.T) {
	c := twoSiteCluster()
	c.StartHeldRotation("beta", 10)
	c.Crash("beta")
	c.BeginPoll(1)
	c.Tick()
	c.Recover("beta", false, false)
	if c.byName["beta"].keyRotating {
		t.Fatal("the rotation survived its server's crash")
	}
}

// The long rotations reach what they exist for: over a range of seeds,
// trials with them run clean; read-only sites see the watchdog's required
// fence deferred, and writable ones cut off from the operator see their
// fence time out behind the rotation and mysqld restarted.
func TestSidecarRotationFaults_SweepReachesDeferralAndRestart(t *testing.T) {
	trials, deferred, timedOut, restarted := 0, 0, 0, 0
	for seed := uint64(1); seed <= 1000 && (deferred < 5 || timedOut < 5 || restarted < 5); seed++ {
		tr := GenerateTrial(seed)
		var rot *Op
		for i, op := range tr.Ops {
			if op.Kind == OpSidecarRotation {
				rot = &tr.Ops[i]
			}
		}
		if rot == nil {
			continue
		}
		trials++
		res := RunTrial(tr, true, nil)
		if res.Failed() {
			t.Fatalf("seed %d failed: %v\n%s", seed, res.Violations, tr)
		}
		killedHere := false
		for _, e := range res.Events {
			switch {
			case e.Kind == EvSidecarFenceDeferred && e.Outcome == "deferred" && e.Detail == mysql.FenceRequired.String():
				deferred++
			case e.Kind == EvSidecarFenceDeferred && e.Outcome == "timedOut":
				timedOut++
			case e.Kind == EvSidecarKillMySQLD && e.Site == rot.Site && rot.K == 1 && !killedHere:
				killedHere = true
				restarted++
			}
		}
	}
	if deferred < 5 || timedOut < 5 || restarted < 5 {
		t.Fatalf("over %d trials with a long rotation: %d required fences deferred, %d timed out, %d restarts; want at least 5 of each", trials, deferred, timedOut, restarted)
	}
}

// A K=1 rotation's partition and an ordinary partition (or a silent
// witness) of the same site are independent causes of its cut from the
// operator: each heal releases only its own, and the site stays cut off
// while the other stands, in either order.
func TestSidecarRotation_HealReleasesOnlyItsOwnPartition(t *testing.T) {
	type step struct {
		op       Op
		wantDown bool
	}
	rotation := Op{Kind: OpSidecarRotation, Site: "beta", N: 20, K: 1}
	rotationHeal := Op{Kind: OpSidecarRotationHeal, Site: "beta"}
	part := Op{Kind: OpPartOpSite, Site: "beta"}
	partHeal := Op{Kind: OpHealOpSite, Site: "beta"}
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"partition, then rotation; the rotation heals first", []step{{part, true}, {rotation, true}, {rotationHeal, true}, {partHeal, false}}},
		{"partition, then rotation; the partition heals first", []step{{part, true}, {rotation, true}, {partHeal, true}, {rotationHeal, false}}},
		{"rotation, then partition; the rotation heals first", []step{{rotation, true}, {part, true}, {rotationHeal, true}, {partHeal, false}}},
		{"rotation, then partition; the partition heals first", []step{{rotation, true}, {part, true}, {partHeal, true}, {rotationHeal, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := twoSiteCluster()
			r := &trialRunner{cluster: c}
			for i, s := range tc.steps {
				r.applyOp(s.op, i+1)
				if got := truthNamed(c.Truth(), "beta").OpLinkDown; got != s.wantDown {
					t.Fatalf("after %s (step %d): operator link down=%v, want %v", s.op.Kind, i+1, got, s.wantDown)
				}
			}
		})
	}
	t.Run("silent witness and rotation", func(t *testing.T) {
		for _, witnessHealsFirst := range []bool{true, false} {
			c := twoSiteCluster()
			r := &trialRunner{cluster: c}
			r.applyOp(rotation, 1)
			c.SetOperatorLinkCause("beta", opLinkSilentWitness, true)
			first, second := func() { r.applyOp(rotationHeal, 2) }, func() { r.applyOp(Op{Kind: OpSilentWitnessHeal, Site: "beta"}, 3) }
			if witnessHealsFirst {
				first, second = second, first
			}
			first()
			if !truthNamed(c.Truth(), "beta").OpLinkDown {
				t.Fatalf("witnessHealsFirst=%v: one heal ended the other cause's cut", witnessHealsFirst)
			}
			second()
			if truthNamed(c.Truth(), "beta").OpLinkDown {
				t.Fatalf("witnessHealsFirst=%v: the link stayed down with no cause left", witnessHealsFirst)
			}
		}
	})
	t.Run("the final heal releases every cause", func(t *testing.T) {
		c := twoSiteCluster()
		r := &trialRunner{cluster: c}
		r.applyOp(part, 1)
		r.applyOp(rotation, 2)
		c.SetOperatorLinkCause("beta", opLinkSilentWitness, true)
		c.HealOperatorLink("beta")
		if truthNamed(c.Truth(), "beta").OpLinkDown {
			t.Fatal("the link stayed down after the final heal")
		}
		r.applyOp(rotationHeal, 3)
		r.applyOp(part, 4)
		r.applyOp(partHeal, 5)
		if truthNamed(c.Truth(), "beta").OpLinkDown {
			t.Fatal("a released cause came back")
		}
	})
}
