package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// rotationTestUUID is the server_uuid of the rotated replica in these
// tests.
const rotationTestUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"

// rotationTestKey is the replica's InnoDB master key data_id id.
func rotationTestKey(id int) string {
	return fmt.Sprintf("INNODBKey-%s-%d", rotationTestUUID, id)
}

// keyringDoc is a component_keyring_file document holding dataIDs.
func keyringDoc(dataIDs ...string) []byte {
	var b strings.Builder
	b.WriteString(`{"version":"1.0","elements":[`)
	for i, id := range dataIDs {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"user":"","data_id":%q,"data_type":"AES","data":"00","extension":[]}`, id)
	}
	b.WriteString("]}")
	return []byte(b.String())
}

// testEscrowDoc is the escrowed keyring of the encryption reconcile tests:
// a keyring document with one InnoDB master key, the baseline a rotation
// of a site sealed against it starts from.
var testEscrowDoc = keyringDoc("MySQLReplicationKey_"+rotationTestUUID, rotationTestKey(1))

// --- a replica that can be rotated -----------------------------------

// rotMySQL models a replica's server for the operator's rotation: its
// read-only flags (the embedded mockMySQL's), its InnoDB master keys, and
// a rotation running on it, whoever started it. A rotation stores its key
// when it starts and keeps running when its client gives up, as MySQL
// does.
type rotMySQL struct {
	*mockMySQL
	tm *TopologyManager

	rmu       sync.Mutex
	keys      []string
	running   bool
	calls     int
	gateHeld  []bool
	baselines [][]string
	// fenceWrites counts the super_read_only=ON writes of
	// FenceReadOnlyFollower.
	fenceWrites int
	fenceErr    error
	// block, when set, keeps a rotation running until it is closed or
	// the caller's context ends; started is closed when one begins.
	block   chan struct{}
	started chan struct{}
	// results override the next calls' outcome.
	results []rotResult
	// quiesceErr fails KeyRotationQuiescence (a server that does not
	// answer); sessionListed keeps the operator's rotation session listed.
	quiesceErr    error
	sessionListed bool
	quiesceCalls  int
}

type rotResult struct {
	res mysql.FollowerKeyRotationResult
	err error
}

func newRotMySQL(sro bool) *rotMySQL {
	healthy := &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}
	return &rotMySQL{
		mockMySQL: &mockMySQL{readOnly: true, superReadOnly: sro, replicaStatusVal: healthy},
		keys:      []string{rotationTestKey(1)},
	}
}

func (r *rotMySQL) flags() (ro, sro bool) {
	r.mockMySQL.mu.Lock()
	defer r.mockMySQL.mu.Unlock()
	return r.mockMySQL.readOnly, r.mockMySQL.superReadOnly
}

func (r *rotMySQL) setSRO(on bool) {
	r.mockMySQL.mu.Lock()
	r.mockMySQL.superReadOnly = on
	r.mockMySQL.mu.Unlock()
}

func (r *rotMySQL) CheckReadOnlyFlags(context.Context) (bool, bool, error) {
	r.mockMySQL.mu.Lock()
	defer r.mockMySQL.mu.Unlock()
	r.mockMySQL.checkReadOnlyCalls++
	return r.mockMySQL.readOnly, r.mockMySQL.superReadOnly, r.mockMySQL.err
}

func (r *rotMySQL) RotateFollowerInnoDBMasterKey(ctx context.Context, baseline []string) (mysql.FollowerKeyRotationResult, error) {
	r.rmu.Lock()
	r.calls++
	r.gateHeld = append(r.gateHeld, r.tm != nil && r.tm.followerMutationGate.busy())
	r.baselines = append(r.baselines, slices.Clone(baseline))
	if len(r.results) > 0 {
		next := r.results[0]
		r.results = r.results[1:]
		r.rmu.Unlock()
		return next.res, next.err
	}
	res := mysql.FollowerKeyRotationResult{FollowerMasterKeyResult: mysql.FollowerMasterKeyResult{ServerUUID: rotationTestUUID, SessionID: 7}}
	res.NewKeys = mysql.InnoDBMasterKeysNotIn(r.keys, rotationTestUUID, baseline)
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
	r.keys = append(r.keys, rotationTestKey(len(r.keys)+1))
	block, started := r.block, r.started
	r.rmu.Unlock()
	if started != nil {
		close(started)
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			// The client gave up; the server keeps rotating.
			res.RotationRunning = true
			return res, fmt.Errorf("%w: the rotation outlived its client: %w", mysql.ErrFenceNotRestored, ctx.Err())
		}
	}
	r.rmu.Lock()
	r.running = false
	res.NewKeys = mysql.InnoDBMasterKeysNotIn(r.keys, rotationTestUUID, baseline)
	r.rmu.Unlock()
	r.setSRO(true)
	res.FenceRestored = true
	res.Rotated = true
	return res, nil
}

// finish ends a rotation the server was still running after its client
// gave up.
func (r *rotMySQL) finish() {
	r.rmu.Lock()
	r.running = false
	r.rmu.Unlock()
}

func (r *rotMySQL) FenceReadOnlyFollower(context.Context) (mysql.FollowerFenceResult, error) {
	ro, sro := r.flags()
	res := mysql.FollowerFenceResult{ServerUUID: rotationTestUUID, ReadOnly: ro, SuperReadOnly: sro}
	r.rmu.Lock()
	defer r.rmu.Unlock()
	if r.fenceErr != nil {
		return res, r.fenceErr
	}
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

func (r *rotMySQL) KeyRotationQuiescence(_ context.Context, _ string, _ uint64) (mysql.KeyRotationQuiescence, error) {
	r.rmu.Lock()
	defer r.rmu.Unlock()
	r.quiesceCalls++
	res := mysql.KeyRotationQuiescence{ServerUUID: rotationTestUUID, SessionListed: r.sessionListed}
	if r.running {
		res.RunningSessions = []uint64{7}
	}
	// An error comes with whatever was read before it (a partial answer).
	return res, r.quiesceErr
}

func (r *rotMySQL) rotationCalls() int {
	r.rmu.Lock()
	defer r.rmu.Unlock()
	return r.calls
}

func (r *rotMySQL) writes() int {
	r.rmu.Lock()
	defer r.rmu.Unlock()
	return r.fenceWrites
}

// rotationTopology builds a manager whose dc1 is the writable primary and
// dc2 a healthy, fenced read-only replica being rotated: its rotation is
// requested from baseline [key 1] and the site is promotion-blocked.
func rotationTopology(t *testing.T) (*TopologyManager, *rotMySQL) {
	t.Helper()
	dc1 := &mockMySQL{readOnly: false}
	dc2 := newRotMySQL(true)
	cfg := testTopologyConfig()
	cfg.Namespace = "rot-" + strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-")
	tm := NewTopologyManager(cfg, []mysql.Checker{dc1, dc2}, NewFailoverController(testLogger()), nil, nil, BootstrapConfig{},
		newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	tm.failoverCooldown = 0
	dc2.tm = tm
	now := tm.clock.Now()
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[0].lastSeen = state.StateWritable, now
	tm.sites[1].state, tm.sites[1].lastSeen = state.StateReadOnly, now
	tm.sites[1].sourceConvergenceState = sourceConvergenceConverged
	tm.lastActiveSite = "dc1"
	tm.mu.Unlock()
	tm.SetKeyringRotationBlocked([]string{"dc2"})
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	t.Cleanup(func() {
		tm.abortFollowerKeyRotation(errRotationManagerStopped)
		tm.joinWork()
		// The polls set per-site gauges under this test's namespace; a
		// process-wide series leak makes other tests' collectors block.
		clearManagedSiteGauges(tm)
		labels := map[string]string{"namespace": cfg.Namespace}
		metrics.KeyringFollowerRotationsTotal.DeletePartialMatch(labels)
		metrics.FollowerFenceRepairsTotal.DeletePartialMatch(labels)
	})
	return tm, dc2
}

func rotationCount(tm *TopologyManager, outcome string) float64 {
	return testutil.ToFloat64(metrics.KeyringFollowerRotationsTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, "dc2", outcome))
}

// The rotation runs off the poll, in a section that holds the
// follower-mutation gate until the server is done: the poll returns at
// once, handoffs wait, a withdrawal waits and is refused rather than
// aborting it. The outcome is recorded before the gate is released, and
// the next check settles it without a second rotation.
func TestFollowerKeyRotation_RunsOffThePollHoldingTheGate(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.block, dc2.started = make(chan struct{}), make(chan struct{})

	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	<-dc2.started
	if !tm.followerMutationGate.busy() {
		t.Fatal("the rotation section does not hold the follower-mutation gate")
	}
	if !dc2.gateHeld[0] || !slices.Equal(dc2.baselines[0], []string{rotationTestKey(1)}) {
		t.Fatalf("rotation call: gate held %v, baseline %v", dc2.gateHeld, dc2.baselines)
	}
	tm.mu.RLock()
	active := tm.followerKeyActiveLocked("dc2")
	tm.mu.RUnlock()
	if !active {
		t.Fatal("a rotation in flight is not active for the roll guard")
	}
	// A planned failover's claim waits (Wait{RecoveryInFlight}) and
	// retries; it is granted once the rotation is done (below).
	published := false
	if err := tm.followerMutationGate.tryAdmit("run-1", time.Second, func() { published = true }); err != errGateBusy || published {
		t.Fatalf("planned claim beside the rotation = %v (published=%v), want errGateBusy", err, published)
	}
	// The poll goes on meanwhile and starts no second section.
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if got := dc2.rotationCalls(); got != 1 {
		t.Fatalf("rotations while one runs = %d, want 1", got)
	}
	// A withdrawal waits for it and is refused, without aborting it.
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := tm.withdrawFollowerKey(short, "dc2", nil)
	cancel()
	if err == nil {
		t.Fatal("a withdrawal returned while the rotation runs")
	}
	if tm.followerMasterKey.inFlight == nil {
		t.Fatal("the withdrawal aborted the rotation")
	}
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})

	close(dc2.block)
	tm.joinWork()
	if tm.followerMutationGate.busy() || tm.followerMasterKey.inFlight != nil {
		t.Fatal("the section did not end with the rotation")
	}
	if ro, sro := dc2.flags(); !ro || !sro {
		t.Fatalf("after the rotation read_only=%v super_read_only=%v, want both ON", ro, sro)
	}
	if tm.followerKeyRotationSettled("dc2") {
		t.Fatal("settled by the rotation itself; only a check before any write settles")
	}
	// The planned claim that waited is admitted now; its entry expired
	// meanwhile or is renewed by its retry.
	if err := tm.followerMutationGate.tryAdmit("run-1", time.Second, func() { published = true }); err != nil || !published {
		t.Fatalf("planned claim after the rotation = %v (published=%v), want admitted", err, published)
	}
	if got := rotationCount(tm, "success"); got != 1 {
		t.Fatalf("rotations{outcome=success} = %v, want 1", got)
	}

	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	tm.joinWork()
	if !tm.followerKeyRotationSettled("dc2") {
		t.Fatal("the check after the rotation did not settle it")
	}
	if got := len(dc2.keys); got != 2 {
		t.Fatalf("keys = %v, want exactly one new key", dc2.keys)
	}
	if got := rotationCount(tm, "already"); got != 0 {
		t.Fatalf("the operator's own rotation was counted again as already rotated (%v)", got)
	}
}

// The rotation target must be promotion-blocked inside the gate, so the
// fence restore after it can never land on a primary.
func TestFollowerKeyRotation_OnlyOnAPromotionBlockedTarget(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.mu.Lock()
	tm.keyringRotationBlocked, tm.keyringRotationReserved = nil, nil
	tm.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	tm.joinWork()
	if got := dc2.rotationCalls(); got != 0 {
		t.Fatalf("rotations of a promotable site = %d, want 0", got)
	}
}

// A retiring manager's rotation ends its wait at once, client side only:
// nothing is sent to the server, the fence is owed (kind rotate), and the
// gate is free within milliseconds, so the new manager's emergency
// promotion is not held. The owed fence waits, read-only, while the
// server still rotates, then is raised; a replacement manager receives it.
func TestFollowerKeyRotation_AbortOnRetireOwesTheFence(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.block, dc2.started = make(chan struct{}), make(chan struct{})
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	<-dc2.started

	start := time.Now()
	tm.abortFollowerKeyRotation(errRotationManagerRetired)
	tm.joinWork()
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the abort took %v", took)
	}
	if tm.followerMutationGate.busy() {
		t.Fatal("an aborted section still holds the gate")
	}
	owed, rotation := tm.FollowerFenceOwedForSim("dc2")
	if !owed || !rotation {
		t.Fatalf("owed=%v rotation=%v, want a rotation's fence owed", owed, rotation)
	}
	if got := rotationCount(tm, "aborted"); got != 1 {
		t.Fatalf("rotations{outcome=aborted} = %v, want 1", got)
	}
	if _, sro := dc2.flags(); sro {
		t.Fatal("the abort wrote super_read_only")
	}

	next := NewTopologyManager(tm.cfg, []mysql.Checker{&mockMySQL{}, dc2}, NewFailoverController(testLogger()), nil, nil, BootstrapConfig{},
		newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	next.carryFollowerKeyFences(tm)
	if owed, rotation := next.FollowerFenceOwedForSim("dc2"); !owed || !rotation {
		t.Fatal("the replacement manager did not receive the owed rotation fence")
	}

	// Still rotating: the owed restore sends nothing.
	tm.restoreOwedFollowerFences(context.Background())
	if dc2.writes() != 0 {
		t.Fatal("a fence write was sent while the rotation runs")
	}
	if owed, _ := tm.FollowerFenceOwedForSim("dc2"); !owed {
		t.Fatal("the obligation was dropped while the rotation runs")
	}
	// A seal roll is refused while the fence is owed.
	if err := tm.withdrawFollowerKey(context.Background(), "dc2", nil); err == nil {
		t.Fatal("a pod replacement was allowed while the rotation may still run")
	}

	dc2.finish()
	tm.restoreOwedFollowerFences(context.Background())
	if owed, _ := tm.FollowerFenceOwedForSim("dc2"); owed {
		t.Fatal("the fence is still owed after the rotation ended")
	}
	if _, sro := dc2.flags(); !sro || dc2.writes() != 1 {
		t.Fatalf("super_read_only=%v after %d writes, want ON after 1", sro, dc2.writes())
	}
}

// A rotation that loses its client while a withdrawal waits for it owes
// its fence before it releases the gate; the withdrawal decides on that
// obligation after its wait, so the pod is not replaced while the server
// may still be rotating (F1).
func TestWithdrawFollowerKey_RotationAbortedDuringTheWait(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.block, dc2.started = make(chan struct{}), make(chan struct{})
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	<-dc2.started

	done := make(chan error, 1)
	go func() { done <- tm.withdrawFollowerKey(context.Background(), "dc2", nil) }()
	// The withdrawal is parked on the gate behind the rotation.
	deadline := time.Now().Add(5 * time.Second)
	for {
		tm.followerMutationGate.mu.Lock()
		pending := tm.followerMutationGate.pending
		tm.followerMutationGate.mu.Unlock()
		if pending > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the withdrawal never waited at the gate")
		}
		time.Sleep(time.Millisecond)
	}
	// The connection is lost: the section ends, the server rotates on.
	tm.abortFollowerKeyRotation(errRotationTargetUnreachable)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the pod replacement was allowed while the aborted rotation still runs on the server")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the withdrawal did not return after the section ended")
	}
	if owed, rotation := tm.FollowerFenceOwedForSim("dc2"); !owed || !rotation {
		t.Fatal("the rotation's fence is not owed")
	}

	// Once the server is done and the session gone, the replacement goes
	// ahead, and the obligation stays for the next pod.
	dc2.finish()
	if err := tm.withdrawFollowerKey(context.Background(), "dc2", nil); err != nil {
		t.Fatalf("withdrawal once the rotation ended: %v", err)
	}
	if owed, _ := tm.FollowerFenceOwedForSim("dc2"); !owed {
		t.Fatal("the withdrawal dropped the owed fence")
	}
}

// An owed rotation fence refuses a pod replacement only while a rotation
// can still run in that mysqld: the server is asked, and a server that is
// gone (the poll cannot reach it) does not wedge the spec change that
// would repair it (F12).
func TestWithdrawFollowerKey_OwedRotationFenceAsksTheServer(t *testing.T) {
	owe := func(tm *TopologyManager) {
		tm.mu.Lock()
		tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {serverUUID: rotationTestUUID, sessionID: 7, kind: followerKeyRotate}}
		tm.mu.Unlock()
	}
	goneProbe := func(gone bool, err error) mysqldGoneProbe {
		return func(context.Context) (bool, string, error) { return gone, "its mysql container is not running", err }
	}
	unanswered := func(_ *TopologyManager, dc2 *rotMySQL) { dc2.quiesceErr = errors.New("i/o timeout") }
	for _, tc := range []struct {
		name    string
		setup   func(tm *TopologyManager, dc2 *rotMySQL)
		gone    mysqldGoneProbe
		refused bool
	}{
		{"rotation running", func(_ *TopologyManager, dc2 *rotMySQL) { dc2.running = true }, nil, true},
		{"session still open", func(_ *TopologyManager, dc2 *rotMySQL) { dc2.sessionListed = true }, nil, true},
		{"quiet", func(*TopologyManager, *rotMySQL) {}, nil, false},
		{"no answer, no evidence", unanswered, nil, true},
		// A failing probe is not evidence that mysqld is gone: connections
		// can be exhausted, or only the operator's path partitioned (R2-1).
		{"no answer, probe failing", func(tm *TopologyManager, dc2 *rotMySQL) {
			unanswered(tm, dc2)
			tm.mu.Lock()
			tm.sites[1].state, tm.sites[1].probeFailed = state.StateUnreachable, true
			tm.mu.Unlock()
		}, nil, true},
		{"no answer, mysqld running", unanswered, goneProbe(false, nil), true},
		{"no answer, pods unreadable", unanswered, goneProbe(false, errors.New("forbidden")), true},
		{"no answer, mysqld gone", unanswered, goneProbe(true, nil), false},
		// The read found a running rotation and then failed: the running
		// evidence refuses, whatever else is known (R2-1).
		{"partial answer naming a running rotation", func(_ *TopologyManager, dc2 *rotMySQL) {
			dc2.running = true
			dc2.quiesceErr = errors.New("look up session 7: i/o timeout")
		}, goneProbe(true, nil), true},
		{"partial answer naming the session", func(_ *TopologyManager, dc2 *rotMySQL) {
			dc2.sessionListed = true
			dc2.quiesceErr = errors.New("i/o timeout")
		}, goneProbe(true, nil), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, dc2 := rotationTopology(t)
			tm.SetFollowerKeyRequests(nil)
			owe(tm)
			tc.setup(tm, dc2)
			err := tm.withdrawFollowerKey(context.Background(), "dc2", tc.gone)
			if (err != nil) != tc.refused {
				t.Fatalf("withdrawal = %v, want refused=%v", err, tc.refused)
			}
			if dc2.quiesceCalls != 1 || dc2.writes() != 0 {
				t.Fatalf("server asked %d times, %d fence writes; want one read and no write", dc2.quiesceCalls, dc2.writes())
			}
			if owed, rotation := tm.FollowerFenceOwedForSim("dc2"); !owed || !rotation {
				t.Fatal("the obligation was dropped")
			}
		})
	}
}

// The evidence that a site's mysqld is gone comes from its pods and nodes,
// never from the operator's failing connections: no pod, a terminating
// pod, a mysql container not running, a missing or NotReady node. A
// running container on a Ready node is not gone (R2-1).
func TestSitePodsMysqldGone(t *testing.T) {
	running := corev1.ContainerStatus{Name: mysqlContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
	waiting := corev1.ContainerStatus{Name: mysqlContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}
	pod := func(name, node string, cs corev1.ContainerStatus, deleting bool) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{cs}}}
		if deleting {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		return p
	}
	nodes := map[string]corev1.ConditionStatus{"ready": corev1.ConditionTrue, "lost": corev1.ConditionUnknown}
	node := func(_ context.Context, name string) (*corev1.Node, error) {
		st, ok := nodes[name]
		switch {
		case name == "unreadable":
			return nil, errors.New("forbidden")
		case !ok:
			return nil, apierrors.NewNotFound(corev1.Resource("nodes"), name)
		}
		return &corev1.Node{Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: st}}}}, nil
	}
	for _, tc := range []struct {
		name    string
		pods    []corev1.Pod
		want    bool
		wantErr bool
	}{
		{"no pod", nil, true, false},
		{"running on a Ready node", []corev1.Pod{pod("p", "ready", running, false)}, false, false},
		{"crash loop", []corev1.Pod{pod("p", "ready", waiting, false)}, true, false},
		{"terminating", []corev1.Pod{pod("p", "ready", running, true)}, true, false},
		{"node not Ready", []corev1.Pod{pod("p", "lost", running, false)}, true, false},
		{"node deleted", []corev1.Pod{pod("p", "gone", running, false)}, true, false},
		{"node unreadable", []corev1.Pod{pod("p", "unreadable", running, false)}, false, true},
		{"one pod gone, one running", []corev1.Pod{pod("a", "ready", waiting, false), pod("b", "ready", running, false)}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gone, why, err := sitePodsMysqldGone(context.Background(), tc.pods, node)
			if gone != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("gone=%v (%s) err=%v, want gone=%v err=%v", gone, why, err, tc.want, tc.wantErr)
			}
			if gone && why == "" {
				t.Fatal("gone without saying why")
			}
		})
	}
}

// A section carried over by a replacement manager before its abort was
// recorded is owed as a rotation fence too.
func TestCarryFollowerKeyFences_InFlightRotation(t *testing.T) {
	prev, _ := rotationTopology(t)
	prev.mu.Lock()
	prev.followerMasterKey.inFlight = &followerKeyInFlight{site: "dc2", kind: followerKeyRotate}
	prev.followerMasterKey.fenceOwed = map[string]owedFence{"dc3": {serverUUID: "u3", sessionID: 3}}
	prev.mu.Unlock()
	next, _ := rotationTopology(t)
	next.carryFollowerKeyFences(prev)
	next.mu.RLock()
	defer next.mu.RUnlock()
	got := next.followerMasterKey.fenceOwed
	if got["dc2"].kind != followerKeyRotate || got["dc3"] != (owedFence{serverUUID: "u3", sessionID: 3}) {
		t.Fatalf("carried fences = %+v", got)
	}
	prev.mu.Lock()
	prev.followerMasterKey.inFlight = nil
	prev.mu.Unlock()
}

// The end of the manager's run (its context) aborts the section too.
func TestFollowerKeyRotation_RunExitAborts(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.block, dc2.started = make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	tm.ensureFollowerMasterKeys(ctx, healthyPoll, false)
	<-dc2.started
	cancel()
	tm.joinWork()
	if owed, rotation := tm.FollowerFenceOwedForSim("dc2"); !owed || !rotation {
		t.Fatal("the run's end did not abort the rotation with its fence owed")
	}
}

// A rotation whose site the poll declares Unreachable is aborted, so a
// client cut off from the server does not hold the gate (and every
// handoff) until the rotation timeout.
func TestFollowerKeyRotation_UnreachableTargetAborts(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.block, dc2.started = make(chan struct{}), make(chan struct{})
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	<-dc2.started
	tm.mu.Lock()
	tm.sites[1].state = state.StateUnreachable
	tm.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	tm.joinWork()
	if owed, rotation := tm.FollowerFenceOwedForSim("dc2"); !owed || !rotation || tm.followerMutationGate.busy() {
		t.Fatalf("owed=%v rotation=%v gate busy=%v; want the section aborted with its fence owed", owed, rotation, tm.followerMutationGate.busy())
	}
}

// A rotation refused with ERROR 1290 (the safety net raised the fence
// before the statement ran) is retried after a short delay, and reported
// in the site's status only once it repeats.
func TestFollowerKeyRotation_FenceRaisedIsRetriedSoon(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	raised := fmt.Errorf("%w: Error 1290", mysql.ErrFenceRaisedDuringRotation)
	for i := 0; i < followerKeyFenceRaisedSurfaceAfter; i++ {
		dc2.results = append(dc2.results, rotResult{err: raised})
	}
	for i := 1; i <= followerKeyFenceRaisedSurfaceAfter; i++ {
		tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
		tm.joinWork()
		tm.mu.RLock()
		wait := tm.followerMasterKey.retryAt["dc2"].Sub(tm.clock.Now())
		tm.mu.RUnlock()
		if wait <= 0 || wait > followerKeyFenceRaisedRetryDelay {
			t.Fatalf("attempt %d: retry in %v, want within %v", i, wait, followerKeyFenceRaisedRetryDelay)
		}
		surfaced := tm.FollowerKeyError("dc2") != ""
		if surfaced != (i >= followerKeyFenceRaisedSurfaceAfter) {
			t.Fatalf("attempt %d: error surfaced = %v", i, surfaced)
		}
		tm.mu.Lock()
		tm.followerMasterKey.retryAt["dc2"] = time.Time{}
		tm.mu.Unlock()
	}
}

// A reclone queued for the site after the rotation was admitted does not
// keep the rotation out (clone admission waits for the rotation); one
// queued before is refused admission instead (ReserveKeyringRotation).
func TestFollowerKeyRotation_ReclonePrecedence(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.mu.Lock()
	tm.reclonePendingSite = "dc2"
	tm.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	tm.joinWork()
	if got := dc2.rotationCalls(); got != 1 {
		t.Fatalf("rotations with a reclone queued after admission = %d, want 1", got)
	}
	// A key creation still stays out of a site with a queued reclone.
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.mu.RLock()
	target, _ := tm.followerMasterKeyTargetLocked("dc2")
	tm.mu.RUnlock()
	if target != nil {
		t.Fatal("a key creation targets a site with a queued reclone")
	}

	fresh, _ := rotationTopology(t)
	fresh.mu.Lock()
	fresh.keyringRotationBlocked, fresh.keyringRotationReserved = nil, nil
	fresh.reclonePendingSite = "dc2"
	fresh.mu.Unlock()
	if ok, why := fresh.ReserveKeyringRotation("dc2"); ok || why != rotationRefusedSiteOwned {
		t.Fatalf("ReserveKeyringRotation with a queued reclone = %v, %q; want %q", ok, why, rotationRefusedSiteOwned)
	}
}

// --- the request store ------------------------------------------------

func TestSetFollowerKeyRequests(t *testing.T) {
	tm, _ := rotationTopology(t)
	baseline := []string{rotationTestKey(2), rotationTestKey(1)}
	tm.SetFollowerKeyRequests([]followerKeyRequest{
		{Site: "dc2", Kind: followerKeyCreate},
		{Site: "dc2", Kind: followerKeyRotate, Baseline: baseline},
		{Site: "dc3", Kind: followerKeyCreate},
		{Site: "dc3", Kind: followerKeyCreate},
	})
	tm.mu.Lock()
	reqs := tm.followerMasterKey.requests
	if len(reqs) != 2 || reqs["dc2"].Kind != followerKeyRotate || reqs["dc3"].Kind != followerKeyCreate ||
		!slices.Equal(reqs["dc2"].Baseline, []string{rotationTestKey(1), rotationTestKey(2)}) {
		t.Fatalf("requests = %+v; a rotation supersedes a creation, baselines are sorted", reqs)
	}
	// Bookkeeping survives an unchanged request and is dropped with a
	// changed or withdrawn one; an owed fence is kept.
	tm.followerMasterKey.settled = map[string]bool{"dc2": true}
	tm.followerMasterKey.lastError = map[string]string{"dc2": "x", "dc3": "y"}
	tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc3": {}}
	tm.mu.Unlock()
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: baseline}})
	if !tm.followerKeyRotationSettled("dc2") || tm.FollowerKeyError("dc2") != "x" || tm.FollowerKeyError("dc3") != "" ||
		!tm.followerFenceOwed("dc3") {
		t.Fatal("an unchanged request lost its bookkeeping, or a withdrawn one kept it")
	}
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(3)}}})
	if tm.followerKeyRotationSettled("dc2") || tm.FollowerKeyError("dc2") != "" {
		t.Fatal("a rotation request with another baseline kept the previous one's settlement")
	}
}

// A check settles only the request it served: a section that ends after
// its request was withdrawn leaves nothing a later request of the site
// could inherit, and a newly published request starts unsettled whatever
// the bookkeeping held (F13).
func TestFollowerKeyRotation_SettledOnlyForTheServedRequest(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	dc2.keys = append(dc2.keys, rotationTestKey(2)) // already rotated: the check settles
	// The check runs off the poll; hold it until the request is gone.
	run := make(chan func(), 1)
	tm.SetFollowerKeyRotationRunnerForSim(func(section func()) { run <- section })
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	section := <-run
	tm.SetFollowerKeyRequests(nil) // the pass that moved the site on
	section()
	tm.mu.RLock()
	stale := tm.followerMasterKey.settled["dc2"]
	tm.mu.RUnlock()
	if stale {
		t.Fatal("a section that served a withdrawn request recorded the site settled")
	}
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	if tm.followerKeyRotationSettled("dc2") {
		t.Fatal("a request published again inherited a settlement no check of it made")
	}

	// Withdrawn and published again, identical, while the section that
	// served the first publication still runs: the section's evidence is
	// not the second publication's (R2-7).
	section = nil
	tm.SetFollowerKeyRotationRunnerForSim(func(sec func()) { section = sec })
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if section == nil {
		t.Fatal("setup: no section started")
	}
	tm.SetFollowerKeyRequests(nil)
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	section()
	if tm.followerKeyRotationSettled("dc2") {
		t.Fatal("a section that served a withdrawn publication settled an identical one published since")
	}
	// The next check, for the current publication, settles it.
	section = nil
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if section == nil {
		t.Fatal("setup: no section for the current publication")
	}
	section()
	if !tm.followerKeyRotationSettled("dc2") {
		t.Fatal("a check of the current publication did not settle it")
	}
	tm.SetFollowerKeyRotationRunnerForSim(nil)

	// Bookkeeping left for a site outside the request set is dropped when
	// the site is requested.
	tm.SetFollowerKeyRequests(nil)
	tm.mu.Lock()
	tm.followerMasterKey.settled = map[string]bool{"dc2": true}
	tm.mu.Unlock()
	tm.SetFollowerKeyRequests([]followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	if tm.followerKeyRotationSettled("dc2") {
		t.Fatal("a newly requested site kept a settlement from before its request")
	}
}

// The roll guard sees every kind: a request, a section in flight, and a
// rotation's owed fence; a creation's owed fence does not hold a roll.
func TestRunner_FollowerKeyActiveCoversEveryKind(t *testing.T) {
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}
	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	tm, _ := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	runner.registerManager(nn, &managedTopology{tm: tm})
	runner.SetFollowerKeyRequests(nn, "", nil)
	set := func(f func(fk *followerMasterKeyState)) {
		tm.mu.Lock()
		tm.followerMasterKey = followerMasterKeyState{}
		f(&tm.followerMasterKey)
		tm.mu.Unlock()
	}
	for _, tc := range []struct {
		name string
		set  func(fk *followerMasterKeyState)
		want bool
	}{
		{"nothing", func(*followerMasterKeyState) {}, false},
		{"rotation requested", func(fk *followerMasterKeyState) {
			fk.requests = map[string]followerKeyRequest{"dc2": {Site: "dc2", Kind: followerKeyRotate}}
		}, true},
		{"rotation in flight", func(fk *followerMasterKeyState) {
			fk.inFlight = &followerKeyInFlight{site: "dc2", kind: followerKeyRotate}
		}, true},
		{"rotation fence owed", func(fk *followerMasterKeyState) {
			fk.fenceOwed = map[string]owedFence{"dc2": {kind: followerKeyRotate}}
		}, true},
		{"creation fence owed", func(fk *followerMasterKeyState) {
			fk.fenceOwed = map[string]owedFence{"dc2": {kind: followerKeyCreate}}
		}, false},
	} {
		set(tc.set)
		if got := runner.FollowerKeyActive(nn, "dc2"); got != tc.want {
			t.Errorf("%s: FollowerKeyActive = %v, want %v", tc.name, got, tc.want)
		}
	}
	set(func(*followerMasterKeyState) {})
}

// --- the follower fence audit -------------------------------------------

// A reachable read-only follower that the probe reads at
// super_read_only=OFF is fenced again within the poll, inside the gate,
// and counted.
func TestAuditFollowerFences_FencesAnUnfencedFollower(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	dc2.setSRO(false)
	tm.Poll(context.Background())
	if _, sro := dc2.flags(); !sro || dc2.writes() != 1 {
		t.Fatalf("super_read_only=%v after %d writes, want fenced once", sro, dc2.writes())
	}
	if got := testutil.ToFloat64(metrics.FollowerFenceRepairsTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, "dc2", "fenced")); got != 1 {
		t.Fatalf("fence repairs{outcome=fenced} = %v, want 1", got)
	}
	tm.Poll(context.Background())
	if dc2.writes() != 1 {
		t.Fatal("a fenced follower was written again")
	}
}

// The audit leaves alone every site another flow owns or that it must
// not write: a promotion target, a clone recipient, the site of a key
// section in flight or owed a fence, one backing off, one whose flag the
// probe did not read, and every poll whose window is closed. A rotation
// running on the server holds the write back.
func TestAuditFollowerFences_Exclusions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		set    func(tm *TopologyManager, dc2 *rotMySQL)
		action state.CrossSiteAction
	}{
		{"promotion awaiting its poll", func(tm *TopologyManager, _ *rotMySQL) { tm.promotionAwaitingPoll = "dc2" }, healthyPoll},
		{"promoted site", func(tm *TopologyManager, _ *rotMySQL) { tm.promotedSite = "dc2" }, healthyPoll},
		{"clone recipient", func(tm *TopologyManager, _ *rotMySQL) {
			tm.bootstrapRecipient, tm.bootstrapPhase = "dc2", BootstrapPhaseCloning
		}, healthyPoll},
		{"queued reclone", func(tm *TopologyManager, _ *rotMySQL) { tm.reclonePendingSite = "dc2" }, healthyPoll},
		{"key section in flight", func(tm *TopologyManager, _ *rotMySQL) {
			tm.followerMasterKey.inFlight = &followerKeyInFlight{site: "dc2", kind: followerKeyRotate}
		}, healthyPoll},
		{"fence owed", func(tm *TopologyManager, _ *rotMySQL) {
			tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {kind: followerKeyRotate}}
		}, healthyPoll},
		{"backing off", func(tm *TopologyManager, _ *rotMySQL) {
			tm.followerMasterKey.auditRetryAt = map[string]time.Time{"dc2": tm.clock.Now().Add(time.Minute)}
		}, healthyPoll},
		{"flag unknown", func(tm *TopologyManager, _ *rotMySQL) { tm.sites[1].superReadOnlyKnown = false }, healthyPoll},
		{"probe failed", func(tm *TopologyManager, _ *rotMySQL) { tm.sites[1].probeFailed = true }, healthyPoll},
		{"failover pending", func(*TopologyManager, *rotMySQL) {}, state.CrossSiteAction{Reason: state.ReasonHealthy, PromotionCandidates: []string{"dc2"}}},
		{"rotation running on the server", func(_ *TopologyManager, dc2 *rotMySQL) { dc2.running = true }, healthyPoll},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, dc2 := rotationTopology(t)
			tm.SetFollowerKeyRequests(nil)
			dc2.setSRO(false)
			tm.mu.Lock()
			tm.sites[1].superReadOnly, tm.sites[1].superReadOnlyKnown = false, true
			tc.set(tm, dc2)
			tm.mu.Unlock()
			tm.auditFollowerFences(context.Background(), tc.action, false)
			if dc2.writes() != 0 {
				t.Fatalf("the audit fenced dc2 while %s", tc.name)
			}
		})
	}
}

// A follower the audit cannot fence now (a rotation still runs there,
// started by an earlier operator process) does not starve the others:
// candidates are taken in turn (F9).
func TestAuditFollowerFences_TakesCandidatesInTurn(t *testing.T) {
	cfg := testTopologyConfig()
	cfg.Namespace = "rot-audit-in-turn"
	cfg.Sites = append(cfg.Sites, SiteTopologyConfig{Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3",
		Role: state.SiteRolePrimaryCandidate, TaintSelector: taintSelector("dc3"), Host: "mysql-dc3"})
	dc2, dc3 := newRotMySQL(false), newRotMySQL(false)
	dc2.running = true
	tm := NewTopologyManager(cfg, []mysql.Checker{&mockMySQL{readOnly: false}, dc2, dc3}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	t.Cleanup(func() {
		metrics.FollowerFenceRepairsTotal.DeletePartialMatch(map[string]string{"namespace": cfg.Namespace})
	})
	now := tm.clock.Now()
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[0].lastSeen = state.StateWritable, now
	for i := 1; i <= 2; i++ {
		tm.sites[i].state, tm.sites[i].lastSeen = state.StateReadOnly, now
		tm.sites[i].superReadOnly, tm.sites[i].superReadOnlyKnown = false, true
	}
	tm.lastActiveSite = "dc1"
	tm.mu.Unlock()

	for poll := 0; poll < 2; poll++ {
		tm.auditFollowerFences(context.Background(), healthyPoll, false)
	}
	if dc2.writes() != 0 {
		t.Fatal("the audit fenced a server that runs a rotation")
	}
	if _, sro := dc3.flags(); !sro || dc3.writes() != 1 {
		t.Fatalf("dc3 super_read_only=%v after %d writes: a rotating dc2 starved the other follower's repair", sro, dc3.writes())
	}
}

// A follower the audit reads at read_only=OFF (it turned writable since
// the poll's probe) is not written, and what the audit read is evidence
// for the write grants (writableElsewhere) until a later probe answers.
func TestAuditFollowerFences_WritableReadIsGrantEvidence(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	tm.mu.Lock()
	tm.sites[1].superReadOnly, tm.sites[1].superReadOnlyKnown = false, true
	tm.mu.Unlock()
	dc2.mockMySQL.mu.Lock()
	dc2.mockMySQL.readOnly, dc2.mockMySQL.superReadOnly = false, false
	dc2.mockMySQL.mu.Unlock()
	tm.auditFollowerFences(context.Background(), healthyPoll, false)
	if dc2.writes() != 0 {
		t.Fatal("the audit fenced a server that reads read_only=OFF")
	}
	if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("writableElsewhere after the audit read dc2 writable = %v, want [dc2]", got)
	}
	// A later probe answers read-only: the probe is the latest observation.
	tm.mu.Lock()
	tm.sites[1].lastSeen, tm.sites[1].lastAnswerWritable = tm.clock.Now().Add(time.Second), false
	tm.mu.Unlock()
	if got := tm.writableElsewhere("dc1"); len(got) != 0 {
		t.Fatalf("writableElsewhere after a later read-only probe = %v, want none", got)
	}
}

// The key rotation's check and a rotation's fence restore that read the
// follower at read_only=OFF do not write it, and what they read is
// evidence for the write grants.
func TestFollowerKeyRotation_WritableReadIsGrantEvidence(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.recordFollowerKeyRotationOutcome(followerKeyRequest{Site: "dc2", Kind: followerKeyRotate}, mysql.FollowerKeyRotationResult{}, mysql.ErrFollowerWritable, nil)
	if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("writableElsewhere after the rotation read dc2 writable = %v, want [dc2]", got)
	}
	dc2.mockMySQL.mu.Lock()
	dc2.mockMySQL.readOnly, dc2.mockMySQL.superReadOnly = false, false
	dc2.mockMySQL.mu.Unlock()
	if _, err := restoreRotationFence(context.Background(), dc2); !errors.Is(err, errFollowerReadsWritable) || dc2.writes() != 0 {
		t.Fatalf("restoreRotationFence = %v after %d writes, want errFollowerReadsWritable and no write", err, dc2.writes())
	}
}

// A repair that fails backs off and is counted.
func TestAuditFollowerFences_FailureBacksOff(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	dc2.setSRO(false)
	dc2.fenceErr = errors.New("Lock wait timeout exceeded")
	tm.mu.Lock()
	tm.sites[1].superReadOnly, tm.sites[1].superReadOnlyKnown = false, true
	tm.mu.Unlock()
	tm.auditFollowerFences(context.Background(), healthyPoll, false)
	if got := testutil.ToFloat64(metrics.FollowerFenceRepairsTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, "dc2", "failed")); got != 1 {
		t.Fatalf("fence repairs{outcome=failed} = %v, want 1", got)
	}
	tm.mu.RLock()
	until := tm.followerMasterKey.auditRetryAt["dc2"]
	tm.mu.RUnlock()
	if !until.After(tm.clock.Now()) {
		t.Fatal("a failed repair does not back off")
	}
}

// The probe samples super_read_only in the same statement when the
// checker can read both flags; otherwise the flag is unknown.
func TestPoll_SamplesSuperReadOnlyFromTheProbe(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	tm.SetKeyringRotationBlocked(nil)
	dc2.mockMySQL.mu.Lock()
	dc2.mockMySQL.err = nil
	dc2.mockMySQL.mu.Unlock()
	tm.Poll(context.Background())
	tm.mu.RLock()
	primary, replica := tm.sites[0], tm.sites[1]
	tm.mu.RUnlock()
	if primary.superReadOnlyKnown {
		t.Error("a checker without CheckReadOnlyFlags reports super_read_only")
	}
	if !replica.superReadOnlyKnown || !replica.superReadOnly {
		t.Errorf("replica super_read_only = %v (known %v), want ON", replica.superReadOnly, replica.superReadOnlyKnown)
	}
}
