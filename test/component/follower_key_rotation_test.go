package component

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// Issue #393: the operator rotates a replica's InnoDB master key itself,
// in a follower-mutation section that runs off the poll, and fences any
// follower left at read_only=ON, super_read_only=OFF (the fence audit).
// These pin what happens across a manager replacement, an operator
// restart, and an emergency failover while a rotation runs.

const rotUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"

func rotKey(n int) string { return fmt.Sprintf("INNODBKey-%s-%d", rotUUID, n) }

// rotReplica is a replica whose server can rotate its InnoDB master key.
// A rotation stores its key when it starts and runs until finish (or a
// release of block); the server keeps rotating when the client gives up,
// as MySQL does. fenceWrites counts the operator's fence writes through
// FenceReadOnlyFollower and the rotation's own restores.
type rotReplica struct {
	*mockMySQL

	rmu         sync.Mutex
	keys        []string
	running     bool
	fenceWrites int
	rotations   int
	block       chan struct{}
	started     chan struct{}
}

func newRotReplica(gtid string) *rotReplica {
	return &rotReplica{
		mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: gtid, replicaStatus: &mysql.ReplicaStatus{
			IORunning: true, SQLRunning: true, SourceHost: "mysql-lion-dc1.default.svc.cluster.local",
		}},
		keys: []string{rotKey(1)},
	}
}

func (r *rotReplica) flags() (ro, sro bool) {
	r.mockMySQL.mu.Lock()
	defer r.mockMySQL.mu.Unlock()
	return r.mockMySQL.readOnly, r.mockMySQL.superReadOnly
}

func (r *rotReplica) setSRO(on bool) {
	r.mockMySQL.mu.Lock()
	r.mockMySQL.superReadOnly = on
	if on {
		r.mockMySQL.readOnly = true
	}
	r.mockMySQL.mu.Unlock()
}

func (r *rotReplica) CheckReadOnlyFlags(ctx context.Context) (bool, bool, error) {
	ro, err := r.mockMySQL.CheckReadOnly(ctx)
	if err != nil {
		return false, false, err
	}
	_, sro := r.flags()
	return ro, sro, nil
}

func (r *rotReplica) FenceReadOnlyFollower(context.Context) (mysql.FollowerFenceResult, error) {
	r.mockMySQL.mu.Lock()
	down := r.mockMySQL.err
	r.mockMySQL.mu.Unlock()
	if down != nil {
		return mysql.FollowerFenceResult{}, down
	}
	ro, sro := r.flags()
	res := mysql.FollowerFenceResult{ServerUUID: rotUUID, ReadOnly: ro, SuperReadOnly: sro}
	r.rmu.Lock()
	defer r.rmu.Unlock()
	if r.running {
		res.RotationRunning = true
		return res, nil
	}
	if !ro || sro {
		return res, nil
	}
	r.fenceWrites++
	r.setSRO(true)
	res.Raised = true
	return res, nil
}

func (r *rotReplica) RotateFollowerInnoDBMasterKey(ctx context.Context, baseline []string) (mysql.FollowerKeyRotationResult, error) {
	res := mysql.FollowerKeyRotationResult{FollowerMasterKeyResult: mysql.FollowerMasterKeyResult{ServerUUID: rotUUID, SessionID: 9}}
	r.rmu.Lock()
	res.NewKeys = mysql.InnoDBMasterKeysNotIn(r.keys, rotUUID, baseline)
	if r.running {
		r.rmu.Unlock()
		res.RotationRunning = true
		return res, nil
	}
	ro, sro := r.flags()
	if len(res.NewKeys) > 0 {
		r.rmu.Unlock()
		res.AlreadyRotated = true
		if !ro {
			return res, mysql.ErrFollowerWritable
		}
		if !sro {
			r.rmu.Lock()
			r.fenceWrites++
			r.rmu.Unlock()
			r.setSRO(true)
			res.FenceRestored = true
		}
		res.Settled = true
		return res, nil
	}
	if !ro {
		r.rmu.Unlock()
		return res, mysql.ErrFollowerWritable
	}
	res.FenceLifted = sro
	r.setSRO(false)
	r.running = true
	r.rotations++
	r.keys = append(r.keys, rotKey(len(r.keys)+1))
	block, started := r.block, r.started
	r.rmu.Unlock()
	if started != nil {
		close(started)
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			res.RotationRunning = true
			return res, fmt.Errorf("%w: the rotation outlived its client: %w", mysql.ErrFenceNotRestored, ctx.Err())
		}
	}
	r.rmu.Lock()
	r.running = false
	r.fenceWrites++
	r.rmu.Unlock()
	r.setSRO(true)
	res.FenceRestored, res.Rotated = true, true
	return res, nil
}

// finish ends a rotation the server kept running after its client left.
func (r *rotReplica) finish() {
	r.rmu.Lock()
	r.running = false
	r.rmu.Unlock()
}

func (r *rotReplica) counts() (fenceWrites, rotations int) {
	r.rmu.Lock()
	defer r.rmu.Unlock()
	return r.fenceWrites, r.rotations
}

// rotHarness is a three-site group: dc1 the primary, dc2 the replica
// being rotated, dc3 another replica.
type rotHarness struct {
	t        *testing.T
	clk      *clock.FakeClock
	logger   *slog.Logger
	cfg      controller.TopologyConfig
	dc1      *mockMySQL
	dc2, dc3 *rotReplica
	dns      *mockDNS
}

func newRotHarness(t *testing.T) *rotHarness {
	t.Helper()
	sites := defaultTwoSiteConfig()
	sites = append(sites, controller.SiteTopologyConfig{
		Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRolePrimaryCandidate,
		TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
	})
	return &rotHarness{
		t:      t,
		clk:    clock.NewFakeClock(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)),
		logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
		cfg: controller.TopologyConfig{
			Name: "lion", Namespace: "rot-" + fmt.Sprint(time.Now().UnixNano()), Sites: sites, PollInterval: int64(50 * time.Millisecond),
			FailureThreshold: 3, RecoveryThreshold: 2, FailoverCooldown: 0,
		},
		dc1: &mockMySQL{readOnly: false, gtidExecuted: "uuid:1-10"},
		dc2: newRotReplica("uuid:1-10"),
		dc3: newRotReplica("uuid:1-10"),
		dns: &mockDNS{},
	}
}

// manager starts a manager of the group, as a process start or a
// replacement does: the encryption reconciler's rotation request for dc2
// and its promotion block are published to it.
func (h *rotHarness) manager() *controller.TopologyManager {
	h.t.Helper()
	fc := controller.NewFailoverController(h.logger)
	tm := controller.NewTopologyManagerWithClock(h.cfg, []mysql.Checker{h.dc1, h.dc2, h.dc3}, fc, nil, nil,
		controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(h.logger), h.dns, h.logger, h.clk)
	tm.SetKeyringRotationBlocked([]string{"dc2"})
	tm.SetFollowerKeyRequestsForSim(controller.FollowerKeyRequestForSim("dc2", true, []string{rotKey(1)}))
	return tm
}

// started polls tm until dc2's rotation has started, for at most 12 polls.
func (h *rotHarness) started(tm *controller.TopologyManager) {
	h.t.Helper()
	for range 12 {
		h.poll(tm, 1)
		select {
		case <-h.dc2.started:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
	h.t.Fatalf("the rotation of dc2 never started (status %+v)", tm.Status())
}

func (h *rotHarness) poll(tm *controller.TopologyManager, n int) {
	for range n {
		tm.Poll(context.Background())
		h.clk.Advance(time.Second)
	}
}

// waitFor polls cond for up to a second of wall time: a rotation section
// runs on a goroutine of its own.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// A manager replaced while its rotation runs aborts the section client
// side within milliseconds (so it never holds the new manager's
// emergency promotion through RetiringBusy), sends nothing, and hands the
// owed fence over. The new manager waits, read-only, while the server
// still rotates, then fences it and settles the rotation without a second
// one.
func TestFollowerKeyRotation_ManagerReplacementMidRotation(t *testing.T) {
	h := newRotHarness(t)
	h.dc2.block, h.dc2.started = make(chan struct{}), make(chan struct{})
	defer close(h.dc2.block)
	old := h.manager()
	h.started(old)

	start := time.Now()
	old.AbortFollowerKeyRotationForSim()
	waitFor(t, "the aborted section to end", func() bool {
		owed, _ := old.FollowerFenceOwedForSim("dc2")
		return owed && !old.ChangingSitesForSim()
	})
	t.Logf("abort to gate release: %v", time.Since(start))
	if _, sro := h.dc2.flags(); sro {
		t.Fatal("the abort sent a fence write behind the running rotation")
	}

	next := h.manager()
	next.CarryFollowerKeyFencesForSim(old)
	if owed, rotation := next.FollowerFenceOwedForSim("dc2"); !owed || !rotation {
		t.Fatal("the replacement did not receive the owed rotation fence")
	}
	writes, _ := h.dc2.counts()
	h.poll(next, 4)
	if w, _ := h.dc2.counts(); w != writes {
		t.Fatalf("fence writes while the server still rotates: %d, want none", w-writes)
	}
	if next.FollowerKeyRotationSettledForSim("dc2") {
		t.Fatal("settled while the rotation still runs")
	}

	h.dc2.finish()
	h.poll(next, 2)
	next.JoinWorkForSim()
	if _, sro := h.dc2.flags(); !sro {
		t.Fatal("the fence was not raised once the rotation ended")
	}
	if owed, _ := next.FollowerFenceOwedForSim("dc2"); owed {
		t.Fatal("the obligation outlived its restore")
	}
	h.poll(next, 1)
	next.JoinWorkForSim()
	if !next.FollowerKeyRotationSettledForSim("dc2") {
		t.Fatal("the rotation did not settle")
	}
	if _, rotations := h.dc2.counts(); rotations != 1 {
		t.Fatalf("rotations = %d, want exactly one", rotations)
	}
}

// An operator restart mid-rotation (no carry: the process is gone): the
// new manager's check finds the rotation still running, reports it
// unsettled (so the reconciler does not seal while the escrow already
// holds the new key) and writes nothing, the fence audit included, until
// the server is done; then the check settles it and raises the fence.
func TestFollowerKeyRotation_OperatorRestartMidRotation(t *testing.T) {
	h := newRotHarness(t)
	h.dc2.block, h.dc2.started = make(chan struct{}), make(chan struct{})
	defer close(h.dc2.block)
	dead := h.manager()
	h.started(dead)

	next := h.manager()
	writes, _ := h.dc2.counts()
	h.poll(next, 5)
	next.JoinWorkForSim()
	if w, _ := h.dc2.counts(); w != writes {
		t.Fatal("a fence write was sent while the previous process's rotation runs")
	}
	if next.FollowerKeyRotationSettledForSim("dc2") {
		t.Fatal("settled while the rotation still runs: the site would be sealed mid-rotation")
	}
	h.dc2.finish()
	h.poll(next, 2)
	next.JoinWorkForSim()
	if !next.FollowerKeyRotationSettledForSim("dc2") {
		t.Fatal("the rotation did not settle once the server finished it")
	}
	if _, sro := h.dc2.flags(); !sro {
		t.Fatal("the fence was not raised")
	}
	if _, rotations := h.dc2.counts(); rotations != 1 {
		t.Fatalf("rotations = %d, want one: the new manager found the key and did not rotate again", rotations)
	}
}

// An operator restart mid-lift: a follower left at read_only=ON,
// super_read_only=OFF by a lift whose restore the dead process never
// confirmed is fenced by the new manager's audit within one poll of its
// window opening.
func TestFollowerFenceAudit_OperatorRestartMidLift(t *testing.T) {
	h := newRotHarness(t)
	h.dc3.setSRO(false)
	tm := h.manager()
	tm.SetFollowerKeyRequestsForSim()
	polls := 0
	for ; polls < 6; polls++ {
		h.poll(tm, 1)
		if _, sro := h.dc3.flags(); sro {
			break
		}
	}
	if _, sro := h.dc3.flags(); !sro {
		t.Fatal("the audit never fenced the unfenced follower")
	}
	// The window opens once the primary is observed writable for the
	// recovery threshold (2 polls).
	if polls > 3 {
		t.Fatalf("fenced after %d polls, want within one poll of the window opening", polls+1)
	}
	if w, _ := h.dc3.counts(); w != 1 {
		t.Fatalf("fence writes = %d, want 1", w)
	}
}

// An emergency failover of the primary during a rotation: the rotating
// replica is refused, the other replica is promoted, and the operator's
// follower fence writes never touch the new primary.
func TestFollowerKeyRotation_EmergencyFailoverDuringRotation(t *testing.T) {
	h := newRotHarness(t)
	h.dc2.block, h.dc2.started = make(chan struct{}), make(chan struct{})
	defer close(h.dc2.block)
	tm := h.manager()
	h.started(tm)
	h.dc1.setError(errDown)
	h.poll(tm, 4)
	if !h.dc2.isReadOnly() {
		t.Fatal("the rotating replica was promoted")
	}
	if h.dc3.isReadOnly() || h.dns.getLastIP() != "3.3.3.3" {
		t.Fatalf("dc3 read-only=%v, DNS %q: want dc3 promoted", h.dc3.isReadOnly(), h.dns.getLastIP())
	}
	writes, _ := h.dc3.counts()
	h.poll(tm, 6)
	if w, _ := h.dc3.counts(); w != writes || h.dc3.isReadOnly() {
		t.Fatalf("follower fence writes on the new primary: %d; read-only=%v", w-writes, h.dc3.isReadOnly())
	}
	if !slices.Contains([]string{"3.3.3.3"}, h.dns.getLastIP()) {
		t.Fatal("DNS moved off the new primary")
	}
}
