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

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

func TestUpdateController_ExecuteOrder(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	var updateOrder []string
	var mu sync.Mutex
	applyUpdate := func(_ context.Context, siteName string) error {
		mu.Lock()
		updateOrder = append(updateOrder, siteName)
		mu.Unlock()
		return nil
	}

	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyUpdate)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	// Verify update order: replica first, then old primary
	if len(updateOrder) != 2 {
		t.Fatalf("expected 2 updates, got %d: %v", len(updateOrder), updateOrder)
	}
	if updateOrder[0] != "dc2" {
		t.Errorf("first update should be replica (dc2), got %s", updateOrder[0])
	}
	if updateOrder[1] != "dc1" {
		t.Errorf("second update should be old primary (dc1), got %s", updateOrder[1])
	}
}

func TestUpdateController_ExecuteTargetsMultipleFollowersWithoutFailover(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	healthy := func() *testutil.FakeMySQL {
		return &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
		}}
	}
	var order []string
	processed, err := uc.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: active}, []UpdateTarget{
		{Name: "candidate", Checker: healthy(), Promotable: true, Drifted: true, ExpectedSource: "primary-internal"},
		{Name: "reader", Checker: healthy(), Drifted: true, ExpectedSource: "primary-internal"},
	}, func(_ context.Context, name string) error { order = append(order, name); return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "candidate,reader" || strings.Join(processed, ",") != "candidate,reader" {
		t.Fatalf("order=%v processed=%v", order, processed)
	}
	if active.Promoted {
		t.Fatal("follower-only drift caused failover")
	}
}

func TestUpdateController_ExecuteTargetsNeverHandsOffToReader(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	reader := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	var applied []string
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: active, Drifted: true}, []UpdateTarget{
		{Name: "reader", Checker: reader, Drifted: true, ExpectedSource: "primary-internal"},
	}, func(_ context.Context, name string) error { applied = append(applied, name); return nil }, nil)
	if err == nil || strings.Contains(strings.Join(applied, ","), "primary") {
		t.Fatalf("err=%v applied=%v", err, applied)
	}
}

func TestUpdateController_ExecuteTargetsSkipsRotationBlockedHandoff(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	rotating := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	sealed := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	var promoted string
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Host: "primary-internal", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "rotating", Host: "rotating-internal", Checker: rotating, Promotable: true, RotationBlocked: true, ExpectedSource: "primary-internal"},
		{Name: "sealed", Host: "sealed-internal", Checker: sealed, Promotable: true, ExpectedSource: "primary-internal"},
	}, func(_ context.Context, name string) error {
		if name == "primary" {
			active.ReplicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "sealed-internal"}
		}
		return nil
	}, func(target, _ string) { promoted = target })
	if err != nil {
		t.Fatal(err)
	}
	if promoted != "sealed" {
		t.Fatalf("promoted = %q, want sealed", promoted)
	}
	if rotating.ReadOnlyVal == false {
		t.Fatal("rotating standby must not be handed off")
	}
}

// The snapshot flags are taken when the update is planned; a rotation stamped
// while followers rolled is visible only to the live re-check at selection.
func TestUpdateController_ExecuteTargetsLiveBlockSkipsHandoffTarget(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	rotating := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	sealed := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	var promoted string
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Host: "primary-internal", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "rotating", Host: "rotating-internal", Checker: rotating, Promotable: true, ExpectedSource: "primary-internal",
			HandoffBlocked: func() error { return errors.New("rotating mid-keyring-rotation (UnsealReason=Rotation)") }},
		{Name: "sealed", Host: "sealed-internal", Checker: sealed, Promotable: true, ExpectedSource: "primary-internal",
			HandoffBlocked: func() error { return nil }},
	}, func(_ context.Context, name string) error {
		if name == "primary" {
			active.ReplicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "sealed-internal"}
		}
		return nil
	}, func(target, _ string) { promoted = target })
	if err != nil {
		t.Fatal(err)
	}
	if promoted != "sealed" {
		t.Fatalf("promoted = %q, want sealed", promoted)
	}
	if !rotating.ReadOnlyVal {
		t.Fatal("a standby blocked live must not be handed off")
	}
}

func TestUpdateController_ExecuteTargetsLiveBlockOnOnlyStandbyFencesNothing(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	standby := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	promoted := false
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "standby", Host: "standby-internal", Checker: standby, Promotable: true, ExpectedSource: "primary-internal",
			HandoffBlocked: func() error { return errors.New("standby mid-keyring-rotation (UnsealReason=Rotation)") }},
	}, func(context.Context, string) error { return nil }, func(string, string) { promoted = true })
	if err == nil || !strings.Contains(err.Error(), "UnsealReason=Rotation") {
		t.Fatalf("err = %v, want the live rotation reason", err)
	}
	if promoted || !standby.ReadOnlyVal {
		t.Fatal("a standby blocked live must not be promoted")
	}
	if slices.Contains(active.Calls, "SetSuperReadOnly(ON)") {
		t.Fatal("the active site was fenced for a handoff that had no eligible target")
	}
}

func TestUpdateController_ExecuteTargetsRefusesWhenOnlyStandbyRotating(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	rotating := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "rotating", Host: "rotating-internal", Checker: rotating, Promotable: true, RotationBlocked: true, Drifted: true, ExpectedSource: "primary-internal"},
	}, func(context.Context, string) error { return nil }, nil)
	if err == nil || !strings.Contains(err.Error(), "UnsealReason=Rotation") {
		t.Fatalf("err = %v, want rotation reason", err)
	}
	if rotating.ReadOnlyVal == false {
		t.Fatal("rotating standby must not be promoted")
	}
}

func TestUpdateController_ExecuteTargetsSkipsReclonePendingHandoff(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	pending := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "pending", Host: "pending-internal", Checker: pending, Promotable: true, ReclonePending: true, Drifted: true, ExpectedSource: "primary-internal"},
	}, func(context.Context, string) error { return nil }, nil)
	if err == nil || !strings.Contains(err.Error(), "pending post-restore reclone") {
		t.Fatalf("err = %v, want pending-reclone reason", err)
	}
	if pending.ReadOnlyVal == false {
		t.Fatal("a standby that still holds pre-restore data must not be promoted")
	}
}

func TestUpdateController_ExecuteTargetsSkipsUnhealthyReader(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	candidate := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	reader := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: false, SQLRunning: false, SourceHost: "primary-internal",
	}}
	var applied []string
	processed, err := uc.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: active}, []UpdateTarget{
		{Name: "candidate", Checker: candidate, Promotable: true, Drifted: true, ExpectedSource: "primary-internal"},
		{Name: "reader", Checker: reader, Drifted: true, ExpectedSource: "primary-internal"},
	}, func(_ context.Context, name string) error {
		applied = append(applied, name)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(applied, ","); got != "candidate" {
		t.Fatalf("applied = %q, want candidate", got)
	}
	if got := strings.Join(processed, ","); got != "candidate" {
		t.Fatalf("processed = %q, want candidate; reader drift must remain", got)
	}
}

func TestUpdateController_ExecuteTargetsDoesNotHandoffSkippedDriftedFollower(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	standby := &flappingChecker{failFirst: true, sourceHost: "primary-internal"}
	var applied []string
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}, Drifted: true,
	}, []UpdateTarget{{
		Name: "standby", Host: "standby-internal", Checker: standby, Promotable: true,
		Drifted: true, ExpectedSource: "primary-internal",
	}}, func(_ context.Context, name string) error {
		applied = append(applied, name)
		return nil
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "no healthy promotable standby") {
		t.Fatalf("ExecuteTargets() error = %v, want no healthy standby", err)
	}
	if standby.tick != 1 {
		t.Fatalf("skipped drifted standby was reprobed for handoff: probes=%d", standby.tick)
	}
	if len(applied) != 0 {
		t.Fatalf("skipped drifted standby or active site was updated: %v", applied)
	}
}

func TestUpdateController_ExecuteTargetsRecordsPromotionBeforeConfirmation(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	standby := &postPromotionProbeFailureChecker{FakeMySQL: &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
		},
	}}
	promoted := ""
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}, Drifted: true,
	}, []UpdateTarget{{
		Name: "standby", Host: "standby-internal", Checker: standby, Promotable: true,
		ExpectedSource: "primary-internal",
	}}, func(context.Context, string) error { return nil }, func(site, _ string) {
		promoted = site
	})
	if err == nil || !strings.Contains(err.Error(), "not confirmed writable") {
		t.Fatalf("ExecuteTargets() error = %v, want confirmation failure", err)
	}
	if promoted != "standby" {
		t.Fatalf("promotion callback site = %q, want standby", promoted)
	}
}

func TestUpdateController_ExecuteTargetsActiveLastRequiresDirectReplica(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	oldPrimary := &testutil.FakeMySQL{ReadOnlyVal: false}
	standby := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "old-primary-internal",
	}}
	reader := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: false, SQLRunning: false, SourceHost: "old-primary-internal",
	}}
	var order []string
	processed, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "old-primary", Host: "old-primary-internal", Checker: oldPrimary, Drifted: true,
	}, []UpdateTarget{
		{Name: "standby", Host: "new-primary-internal", Checker: standby, Promotable: true, Drifted: true, ExpectedSource: "old-primary-internal"},
		{Name: "reader", Host: "reader-internal", Checker: reader, Drifted: true, ExpectedSource: "old-primary-internal"},
	}, func(_ context.Context, name string) error {
		order = append(order, name)
		if name == "old-primary" {
			oldPrimary.ReplicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "new-primary-internal"}
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(order, ","); got != "standby,old-primary" {
		t.Fatalf("update order = %q", got)
	}
	if got := strings.Join(processed, ","); got != "standby,old-primary" {
		t.Fatalf("processed = %q", got)
	}
	if !oldPrimary.ResetReplicaAllCalled || oldPrimary.ChangeReplicationOpts.Host != "new-primary-internal" || !oldPrimary.ReplicaStarted {
		t.Fatalf("old primary was not configured from new authority: reset=%t opts=%+v started=%t",
			oldPrimary.ResetReplicaAllCalled, oldPrimary.ChangeReplicationOpts, oldPrimary.ReplicaStarted)
	}
}

func TestWaitForReplicaReadyExpectedRequiresReadOnlyDirectThreads(t *testing.T) {
	writable := &testutil.FakeMySQL{ReadOnlyVal: false, ReplicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "new-primary"}}
	uc := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	uc.tickInterval = time.Millisecond
	if err := uc.waitForReplicaReadyExpected(context.Background(), writable, "new-primary", 10*time.Millisecond); err != nil {
		t.Fatalf("updated writable follower was not recovered: %v", err)
	}
	if !writable.SuperReadOnlySet || !writable.ReadOnlyVal {
		t.Fatal("updated writable follower was not re-fenced")
	}

	for _, tc := range []struct {
		name    string
		checker *testutil.FakeMySQL
	}{
		{name: "stopped threads", checker: &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{SourceHost: "new-primary"}}},
		{name: "wrong source", checker: &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "old-primary"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uc := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
			uc.tickInterval = time.Millisecond
			if err := uc.waitForReplicaReadyExpected(context.Background(), tc.checker, "new-primary", 10*time.Millisecond); err == nil {
				t.Fatal("unhealthy old primary was accepted")
			}
		})
	}
}

func TestUpdateController_ExecuteTargetsRetainsOldPrimaryOnTimeout(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	oldPrimary := &testutil.FakeMySQL{ReadOnlyVal: false}
	standby := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "old-primary",
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	processed, err := uc.ExecuteTargets(ctx,
		UpdateTarget{Name: "old-primary", Checker: oldPrimary, Drifted: true},
		[]UpdateTarget{{Name: "standby", Host: "new-primary", Checker: standby, Promotable: true, ExpectedSource: "old-primary"}},
		func(context.Context, string) error { return nil }, nil,
	)
	if err == nil {
		t.Fatal("expected old-primary readiness failure")
	}
	if strings.Contains(strings.Join(processed, ","), "old-primary") {
		t.Fatalf("old primary drift was cleared: processed=%v", processed)
	}
}

func TestUpdateController_IsUpdating(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	if uc.IsUpdating() {
		t.Error("should not be updating before Execute")
	}

	// Track IsUpdating during execute via the applyUpdate callback
	var wasUpdating bool
	applyUpdate := func(_ context.Context, _ string) error {
		wasUpdating = uc.IsUpdating()
		return nil
	}

	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyUpdate)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	if !wasUpdating {
		t.Error("IsUpdating should be true during Execute")
	}
	if uc.IsUpdating() {
		t.Error("should not be updating after Execute completes")
	}
}

func TestUpdateController_ConcurrentReject(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	// Block the first Execute in the applyUpdate callback.
	//
	// firstStarted is buffered on purpose. The non-blocking send below has
	// to land whether or not the test goroutine has reached its receive
	// yet: unbuffered, a callback that gets there first drops the signal
	// through the default arm, then parks on blockCh — and the test parks
	// on firstStarted forever, since only the test can close blockCh. That
	// is a genuine deadlock, not a slow test, and it hangs the whole
	// package until the 10m timeout when a loaded runner schedules the
	// callback ahead of the test.
	blockCh := make(chan struct{})
	firstStarted := make(chan struct{}, 1)

	applyFirst := func(_ context.Context, _ string) error {
		select {
		case firstStarted <- struct{}{}:
		default:
		}
		<-blockCh
		return nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyFirst)
	}()

	// Wait for first Execute to start, but fail locally rather than hanging
	// the entire package if a future refactor stops reaching applyUpdate.
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first Execute to reach applyUpdate")
	}

	// Try second Execute - should be rejected
	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL,
		func(_ context.Context, _ string) error { return nil })
	if err == nil {
		t.Error("concurrent Execute should return error")
	}

	// Unblock first Execute
	close(blockCh)
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("first Execute returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first Execute to finish")
	}
}

func TestUpdateController_PhaseProgression(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	if uc.Phase() != UpdatePhaseNone {
		t.Errorf("initial phase should be None, got %s", uc.Phase())
	}

	var phases []UpdatePhase
	applyUpdate := func(_ context.Context, _ string) error {
		phases = append(phases, uc.Phase())
		return nil
	}

	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyUpdate)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	// The applyUpdate callback is called during UpdateReplica and UpdateOldPrimary phases
	if len(phases) != 2 {
		t.Fatalf("expected 2 phase captures, got %d: %v", len(phases), phases)
	}
	if phases[0] != v1beta1.UpdatePhaseUpdateReplica {
		t.Errorf("first apply should be in UpdateReplica phase, got %s", phases[0])
	}
	if phases[1] != v1beta1.UpdatePhaseUpdateOldPrimary {
		t.Errorf("second apply should be in UpdateOldPrimary phase, got %s", phases[1])
	}

	// After completion, phase should be None
	if uc.Phase() != UpdatePhaseNone {
		t.Errorf("phase after Execute should be None, got %s", uc.Phase())
	}
}

func TestUpdateController_ApplyUpdateError(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	applyUpdate := func(_ context.Context, siteName string) error {
		if siteName == "dc2" {
			return fmt.Errorf("simulated deploy error")
		}
		return nil
	}

	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyUpdate)
	if err == nil {
		t.Fatal("Execute should return error when applyUpdate fails")
	}

	// After error, should not be in updating state
	if uc.IsUpdating() {
		t.Error("should not be updating after error")
	}
}

func TestUpdateController_FailoverExecuted(t *testing.T) {
	logger := testutil.TestLogger()
	failoverCtl := NewFailoverController(logger)

	replicaMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "dc1",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	primaryMySQL := &testutil.FakeMySQL{
		ReadOnlyVal: false,
	}

	uc := NewUpdateController(failoverCtl, logger)

	applyUpdate := func(_ context.Context, _ string) error { return nil }

	err := uc.Execute(context.Background(), "dc1", "dc2", replicaMySQL, primaryMySQL, applyUpdate)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	// Verify failover was executed on the replica (candidate)
	calls := replicaMySQL.GetCalls()
	hasStopReplica := false
	hasResetReplicaAll := false
	for _, c := range calls {
		if c == "StopReplica" {
			hasStopReplica = true
		}
		if c == "ResetReplicaAll" {
			hasResetReplicaAll = true
		}
	}
	if !hasStopReplica {
		t.Error("failover should have called StopReplica on replica")
	}
	if !hasResetReplicaAll {
		t.Error("failover should have called ResetReplicaAll on replica")
	}

	// Verify old primary was fenced
	primaryCalls := primaryMySQL.GetCalls()
	hasFence := false
	for _, c := range primaryCalls {
		if c == "SetSuperReadOnly(ON)" {
			hasFence = true
		}
	}
	if !hasFence {
		t.Error("failover should have fenced old primary with SetSuperReadOnly(ON)")
	}
}

func int64Ptr(v int64) *int64 {
	return &v
}

// TestUpdateController_PreconditionRejectsWritableStandby verifies issue #46 fix:
// an ordered update must not start when the standby is writable with no replication.
func TestUpdateController_PreconditionRejectsWritableStandby(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)

	// Standby reports writable — classic stale/unreconfigured pod.
	standby := &testutil.FakeMySQL{ReadOnlyVal: false}
	active := &testutil.FakeMySQL{ReadOnlyVal: false}

	var applyCalls int
	applyUpdate := func(_ context.Context, _ string) error {
		applyCalls++
		return nil
	}

	err := uc.Execute(context.Background(), "dc1", "dc2", standby, active, applyUpdate)
	if err == nil {
		t.Fatal("Execute should reject a writable standby")
	}
	if !strings.Contains(err.Error(), "precondition") {
		t.Errorf("expected precondition error, got: %v", err)
	}
	if applyCalls != 0 {
		t.Errorf("applyUpdate must not be called on precondition failure, got %d calls", applyCalls)
	}
	if uc.IsUpdating() {
		t.Error("IsUpdating must be false after precondition abort")
	}
}

// TestUpdateController_PreconditionRejectsStoppedReplication covers issue #46 case
// where super_read_only=ON but replication threads are not actually running.
func TestUpdateController_PreconditionRejectsStoppedReplication(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)

	standby := &testutil.FakeMySQL{
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:  false,
			SQLRunning: false,
		},
	}
	active := &testutil.FakeMySQL{ReadOnlyVal: false}

	err := uc.Execute(context.Background(), "dc1", "dc2", standby, active,
		func(_ context.Context, _ string) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "not replicating") {
		t.Fatalf("expected 'not replicating' precondition error, got: %v", err)
	}
	if uc.IsUpdating() {
		t.Error("IsUpdating must be false after precondition abort")
	}
}

// TestUpdateController_PreconditionTolerates ProbeError ensures a transient MySQL
// probe error does not add a new reason to fail — existing behaviour preserved.
func TestUpdateController_PreconditionToleratesProbeError(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 5 * time.Millisecond

	// Probe errors on first CheckReadOnly; subsequent calls in waitForReplicaReady
	// see a healthy replica, so Execute proceeds through to completion.
	standby := &testutil.FakeMySQL{
		Err:         errors.New("conn refused"),
		ReadOnlyVal: true,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:           true,
			SQLRunning:          true,
			SourceHost:          "active",
			SecondsBehindSource: int64Ptr(0),
		},
	}
	active := &testutil.FakeMySQL{ReadOnlyVal: false}

	// Clear the error after precondition probe so waitForReplicaReady succeeds.
	go func() {
		time.Sleep(2 * time.Millisecond)
		standby.SetError(nil)
	}()

	err := uc.Execute(context.Background(), "dc1", "dc2", standby, active,
		func(_ context.Context, _ string) error { return nil })
	if err != nil {
		t.Fatalf("probe error must not block Execute, got: %v", err)
	}
}

// TestWaitForReplicaReady_FailFastOnWritableStandby verifies fail-fast aborts in
// ~30s-equivalent of ticks rather than running out the full 5-minute deadline.
func TestWaitForReplicaReady_FailFastOnWritableStandby(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 5 * time.Millisecond
	uc.failFastDuration = 30 * time.Millisecond

	// Writable with no replication source — will never become healthy.
	checker := &testutil.FakeMySQL{
		ReadOnlyVal:      false,
		ReplicaStatusVal: &mysql.ReplicaStatus{}, // empty — no SourceHost
	}

	start := time.Now()
	err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: checker}, nil, 5*time.Minute)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("waitForReplicaReady should abort on writable standby")
	}
	if !strings.Contains(err.Error(), "writable") {
		t.Errorf("expected writable abort error, got: %v", err)
	}
	// Derived threshold (30ms/5ms) × probe time; cap at 1s to catch regression
	// back to 5-min deadline.
	if elapsed > time.Second {
		t.Errorf("fail-fast took too long: %v (expected well under 1s)", elapsed)
	}
}

// TestWaitForReplicaReady_AbortsDespiteTransientProbeErrors is a regression
// test for a deadlock observed in the playground: when the new standby pod
// came up writable with no replication source, the mysql connection pool
// would alternate between successful "writable-no-source" reads and
// "connection refused" errors (from stale conns dialing the evicted pod IP).
// The old implementation reset the writable counter on every probe error,
// pinning it below the fail-fast threshold and holding isUpdating=true
// until the full 5-minute deadline. Probe errors must no longer mask
// sustained writable-no-source observations.
func TestWaitForReplicaReady_AbortsDespiteTransientProbeErrors(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 2 * time.Millisecond
	uc.failFastDuration = 12 * time.Millisecond // threshold = 6 writable ticks

	// Writable with no source; ~1 in 3 probes fails. A pre-fix implementation
	// that reset the counter on each error would never reach the threshold.
	checker := &flappingChecker{writable: true, errorEvery: 3}

	start := time.Now()
	err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: checker}, nil, 2*time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("waitForReplicaReady should abort on sustained writable standby")
	}
	if !strings.Contains(err.Error(), "writable") {
		t.Errorf("expected writable abort error, got: %v", err)
	}
	// Threshold 6 writable observations with 1/3 probes erroring ≈ 9 ticks ≈ 18ms.
	// 500ms is generous slack for scheduler jitter.
	if elapsed > 500*time.Millisecond {
		t.Errorf("fail-fast took too long despite probe errors: %v", elapsed)
	}
}

// TestWaitForReplicaReady_AbortsWhenThreadsStoppedButSourceConfigured
// is a regression test for the playground observation that after a Deployment
// rollout the new standby pod comes up with `@@read_only=0` AND the data
// directory retains master.info from the previous pod — so ShowReplicaStatus
// returns a row with SourceHost set but IO/SQL threads stopped. The original
// fail-fast only matched "no source configured" and missed this shape,
// letting the ordered update hang until the 5-minute deadline while cross-
// site recovery was suppressed.
func TestWaitForReplicaReady_AbortsWhenThreadsStoppedButSourceConfigured(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 2 * time.Millisecond
	uc.failFastDuration = 12 * time.Millisecond

	checker := &testutil.FakeMySQL{
		ReadOnlyVal: false,
		ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning:  false,
			SQLRunning: false,
			SourceHost: "mysql-playground-pdx.bloodraven-playground.svc.cluster.local",
		},
	}

	start := time.Now()
	err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: checker}, nil, time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("waitForReplicaReady should abort on writable standby with stopped replica threads")
	}
	if !strings.Contains(err.Error(), "writable") {
		t.Errorf("expected writable-abort error, got: %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("fail-fast took too long: %v", elapsed)
	}
}

// TestWaitForReplicaReady_AbortsWhenReplicaStatusErrors covers the case where
// CheckReadOnly consistently reports writable but ShowReplicaStatus errors
// every probe (e.g. a permission glitch or one half of the wire closed). The
// !ro observation is sufficient evidence of the bad state on its own; a
// failing replica-status probe must not mask it.
func TestWaitForReplicaReady_AbortsWhenReplicaStatusErrors(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 2 * time.Millisecond
	uc.failFastDuration = 12 * time.Millisecond

	checker := &replicaStatusErrorChecker{writable: true}

	start := time.Now()
	err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: checker}, nil, 2*time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("waitForReplicaReady should abort on sustained writable standby even with ShowReplicaStatus errors")
	}
	if !strings.Contains(err.Error(), "writable") {
		t.Errorf("expected writable abort error, got: %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("fail-fast took too long: %v", elapsed)
	}
}

// TestWaitForReplicaReady_ProbeErrorsAloneDoNotAbortAsWritable complements
// the regression test above: if the standby is only ever unreachable (never
// observed writable), the function must NOT trigger the writable-abort path.
// It exits via the outer deadline instead — the caller's outer budget still
// bounds the hang.
func TestWaitForReplicaReady_ProbeErrorsAloneDoNotAbortAsWritable(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = 2 * time.Millisecond
	uc.failFastDuration = 12 * time.Millisecond

	// errorEvery=1 → every probe errors.
	checker := &flappingChecker{writable: true, errorEvery: 1}

	err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: checker}, nil, 80*time.Millisecond)
	if err == nil {
		t.Fatal("expected deadline timeout")
	}
	if strings.Contains(err.Error(), "writable") {
		t.Errorf("must not hit writable abort when no probe ever succeeded: %v", err)
	}
	if !strings.Contains(err.Error(), "timeout") {
		t.Errorf("expected timeout error, got: %v", err)
	}
}

func TestWaitForReplicaReady_StartsStoppedReplicaThreads(t *testing.T) {
	cases := []struct {
		name           string
		checker        *startableReplicaChecker
		expectedStarts int
	}{
		{
			name:           "stopped threads are started before readiness",
			checker:        &startableReplicaChecker{},
			expectedStarts: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger := testutil.TestLogger()
			uc := NewUpdateController(NewFailoverController(logger), logger)
			uc.tickInterval = time.Millisecond

			if err := uc.waitForReplicaReady(context.Background(), UpdateTarget{Checker: tc.checker}, nil, time.Second); err != nil {
				t.Fatalf("waitForReplicaReady: %v", err)
			}
			if tc.checker.starts < tc.expectedStarts {
				t.Fatalf("expected at least %d START REPLICA calls, got %d", tc.expectedStarts, tc.checker.starts)
			}
		})
	}
}

// flappingChecker is a minimal mysql.Checker that alternates writable responses
// with probe errors to verify the fail-fast counter's reset-on-error behaviour.
type flappingChecker struct {
	mu         sync.Mutex
	writable   bool
	errorEvery int
	failFirst  bool
	sourceHost string
	tick       int
}

func (f *flappingChecker) CheckReadOnly(_ context.Context) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tick++
	if (f.failFirst && f.tick == 1) || (f.errorEvery > 0 && f.tick%f.errorEvery == 0) {
		return false, errors.New("conn refused")
	}
	return !f.writable, nil
}

func (f *flappingChecker) ShowReplicaStatus(_ context.Context) (*mysql.ReplicaStatus, error) {
	return &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: f.sourceHost}, nil
}

func (f *flappingChecker) Promote(_ context.Context) error                  { return nil }
func (f *flappingChecker) SetSuperReadOnly(_ context.Context, _ bool) error { return nil }
func (f *flappingChecker) SetReadOnly(_ context.Context, _ bool) error      { return nil }
func (f *flappingChecker) StopReplica(_ context.Context) error              { return nil }
func (f *flappingChecker) ResetReplicaAll(_ context.Context) error          { return nil }
func (f *flappingChecker) ChangeReplicationSource(_ context.Context, _ mysql.ReplicationSourceOpts) error {
	return nil
}
func (f *flappingChecker) StartReplica(_ context.Context) error { return nil }
func (f *flappingChecker) WaitForRelayLogDrain(_ context.Context, _ time.Duration) error {
	return nil
}
func (f *flappingChecker) EnsureClonePlugin(_ context.Context) error           { return nil }
func (f *flappingChecker) SetCloneDonorList(_ context.Context, _ string) error { return nil }
func (f *flappingChecker) GetGtidExecuted(_ context.Context) (string, error)   { return "", nil }
func (f *flappingChecker) FlushBinaryLogs(_ context.Context) error             { return nil }
func (f *flappingChecker) KillAppConnections(_ context.Context) (int, error)   { return 0, nil }
func (f *flappingChecker) CloneStatus(_ context.Context) (*mysql.CloneStatus, error) {
	return nil, nil
}
func (f *flappingChecker) RotateBinaryLog(_ context.Context) (string, error) {
	return "binlog.000002", nil
}

// PinSession returns a Session over this fake's own methods.
func (f *flappingChecker) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(f), nil
}

func (f *flappingChecker) EnsurePartialRevokes(_ context.Context) error { return nil }

func (f *flappingChecker) CloneInstance(_ context.Context, _, _, _ string, _ bool, _ int) error {
	return nil
}
func (f *flappingChecker) Close() error { return nil }

type postPromotionProbeFailureChecker struct {
	*testutil.FakeMySQL
}

func (c *postPromotionProbeFailureChecker) CheckReadOnly(ctx context.Context) (bool, error) {
	if !c.ReadOnlyVal {
		return false, errors.New("post-promotion probe failed")
	}
	return c.FakeMySQL.CheckReadOnly(ctx)
}

type startableReplicaChecker struct {
	starts int
}

func (s *startableReplicaChecker) CheckReadOnly(_ context.Context) (bool, error) { return true, nil }

func (s *startableReplicaChecker) ShowReplicaStatus(_ context.Context) (*mysql.ReplicaStatus, error) {
	running := s.starts > 0
	return &mysql.ReplicaStatus{
		SourceHost:          "dc1",
		IORunning:           running,
		SQLRunning:          running,
		SecondsBehindSource: int64Ptr(0),
	}, nil
}

func (s *startableReplicaChecker) StartReplica(_ context.Context) error { s.starts++; return nil }

func (s *startableReplicaChecker) Promote(_ context.Context) error                  { return nil }
func (s *startableReplicaChecker) SetSuperReadOnly(_ context.Context, _ bool) error { return nil }
func (s *startableReplicaChecker) SetReadOnly(_ context.Context, _ bool) error      { return nil }
func (s *startableReplicaChecker) StopReplica(_ context.Context) error              { return nil }
func (s *startableReplicaChecker) ResetReplicaAll(_ context.Context) error          { return nil }
func (s *startableReplicaChecker) ChangeReplicationSource(_ context.Context, _ mysql.ReplicationSourceOpts) error {
	return nil
}
func (s *startableReplicaChecker) WaitForRelayLogDrain(_ context.Context, _ time.Duration) error {
	return nil
}
func (s *startableReplicaChecker) EnsureClonePlugin(_ context.Context) error           { return nil }
func (s *startableReplicaChecker) SetCloneDonorList(_ context.Context, _ string) error { return nil }
func (s *startableReplicaChecker) GetGtidExecuted(_ context.Context) (string, error)   { return "", nil }
func (s *startableReplicaChecker) FlushBinaryLogs(_ context.Context) error             { return nil }
func (s *startableReplicaChecker) KillAppConnections(_ context.Context) (int, error)   { return 0, nil }
func (s *startableReplicaChecker) CloneStatus(_ context.Context) (*mysql.CloneStatus, error) {
	return nil, nil
}
func (s *startableReplicaChecker) RotateBinaryLog(_ context.Context) (string, error) {
	return "binlog.000002", nil
}

// PinSession returns a Session over this fake's own methods.
func (s *startableReplicaChecker) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(s), nil
}

func (s *startableReplicaChecker) EnsurePartialRevokes(_ context.Context) error { return nil }

func (s *startableReplicaChecker) CloneInstance(_ context.Context, _, _, _ string, _ bool, _ int) error {
	return nil
}
func (s *startableReplicaChecker) Close() error { return nil }

// replicaStatusErrorChecker always succeeds at CheckReadOnly but always fails
// ShowReplicaStatus — exercising the case where the writable observation must
// drive fail-fast on its own.
type replicaStatusErrorChecker struct {
	writable bool
}

func (r *replicaStatusErrorChecker) CheckReadOnly(_ context.Context) (bool, error) {
	return !r.writable, nil
}

func (r *replicaStatusErrorChecker) ShowReplicaStatus(_ context.Context) (*mysql.ReplicaStatus, error) {
	return nil, errors.New("show replica status failed")
}

func (r *replicaStatusErrorChecker) Promote(_ context.Context) error                  { return nil }
func (r *replicaStatusErrorChecker) SetSuperReadOnly(_ context.Context, _ bool) error { return nil }
func (r *replicaStatusErrorChecker) SetReadOnly(_ context.Context, _ bool) error      { return nil }
func (r *replicaStatusErrorChecker) StopReplica(_ context.Context) error              { return nil }
func (r *replicaStatusErrorChecker) ResetReplicaAll(_ context.Context) error          { return nil }
func (r *replicaStatusErrorChecker) ChangeReplicationSource(_ context.Context, _ mysql.ReplicationSourceOpts) error {
	return nil
}
func (r *replicaStatusErrorChecker) StartReplica(_ context.Context) error { return nil }
func (r *replicaStatusErrorChecker) WaitForRelayLogDrain(_ context.Context, _ time.Duration) error {
	return nil
}
func (r *replicaStatusErrorChecker) EnsureClonePlugin(_ context.Context) error           { return nil }
func (r *replicaStatusErrorChecker) SetCloneDonorList(_ context.Context, _ string) error { return nil }
func (r *replicaStatusErrorChecker) FlushBinaryLogs(_ context.Context) error             { return nil }
func (r *replicaStatusErrorChecker) GetGtidExecuted(_ context.Context) (string, error) {
	return "", nil
}
func (r *replicaStatusErrorChecker) KillAppConnections(_ context.Context) (int, error) { return 0, nil }
func (r *replicaStatusErrorChecker) CloneStatus(_ context.Context) (*mysql.CloneStatus, error) {
	return nil, nil
}
func (r *replicaStatusErrorChecker) RotateBinaryLog(_ context.Context) (string, error) {
	return "binlog.000002", nil
}

// PinSession returns a Session over this fake's own methods.
func (r *replicaStatusErrorChecker) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(r), nil
}

func (r *replicaStatusErrorChecker) EnsurePartialRevokes(_ context.Context) error { return nil }

func (r *replicaStatusErrorChecker) CloneInstance(_ context.Context, _, _, _ string, _ bool, _ int) error {
	return nil
}
func (r *replicaStatusErrorChecker) Close() error { return nil }

// flakyReadOnlyChecker fails CheckReadOnly for the first failFor calls (all
// calls when failFor < 0) and defers to the embedded fake afterwards.
type flakyReadOnlyChecker struct {
	*testutil.FakeMySQL
	mu      sync.Mutex
	failFor int
	calls   int
}

func (c *flakyReadOnlyChecker) CheckReadOnly(ctx context.Context) (bool, error) {
	c.mu.Lock()
	c.calls++
	fail := c.failFor < 0 || c.calls <= c.failFor
	c.mu.Unlock()
	if fail {
		return false, errors.New("dial tcp: connection refused")
	}
	return c.FakeMySQL.CheckReadOnly(ctx)
}

func TestExecuteTargetsAbortsFollowerWaitWhenActivePrimaryIsLost(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	uc.primaryLossWindow = 10 * time.Millisecond
	active := &flakyReadOnlyChecker{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: false}}
	// The follower is read-only and pointed at the primary but its threads
	// can never come up: the primary it replicates from is gone.
	standby := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	applied := false
	applyUpdate := func(_ context.Context, name string) error {
		if name == "standby" {
			applied = true
			// The roll restarts the replica; its threads are down until the
			// (now dead) primary answers again.
			standby.ReplicaStatusVal = &mysql.ReplicaStatus{SourceHost: "primary-internal"}
			active.mu.Lock()
			active.failFor = -1
			active.mu.Unlock()
		}
		return nil
	}

	done := make(chan error, 1)
	go func() {
		_, err := uc.ExecuteTargets(context.Background(),
			UpdateTarget{Name: "primary", Host: "primary-internal", Checker: active},
			[]UpdateTarget{{Name: "standby", Checker: standby, Promotable: true, Drifted: true, ExpectedSource: "primary-internal"}},
			applyUpdate, nil)
		done <- err
	}()

	select {
	case err := <-done:
		if !applied {
			t.Fatal("standby was never updated")
		}
		if !errors.Is(err, errActivePrimaryLost) {
			t.Fatalf("ExecuteTargets() error = %v, want errActivePrimaryLost", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("follower wait did not abort after the active primary was lost; failover stays suppressed for the 5m timeout")
	}
	if uc.IsUpdating() {
		t.Fatal("update lock still held after abort; cross-site actions would stay suppressed")
	}
}

// lateReplicaChecker reports stopped threads until after the first n
// ShowReplicaStatus calls, then a healthy direct replica.
type lateReplicaChecker struct {
	*testutil.FakeMySQL
	mu    sync.Mutex
	after int
	calls int
}

func (c *lateReplicaChecker) ShowReplicaStatus(_ context.Context) (*mysql.ReplicaStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.calls > c.after {
		return &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "primary-internal"}, nil
	}
	return &mysql.ReplicaStatus{SourceHost: "primary-internal"}, nil
}

func TestWaitForReplicaReadyWatchingToleratesPrimaryProbeBlip(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	uc.primaryLossWindow = 10 * time.Millisecond
	// A single failed probe must not end the update. Replication is not up
	// for the first ticks so the loop reaches the primary probe.
	primary := &flakyReadOnlyChecker{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: false}, failFor: 1}
	follower := &lateReplicaChecker{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: true}, after: 5}
	if err := uc.waitForReplicaReadyWatching(context.Background(), follower, "primary-internal", primary, 5*time.Second); err != nil {
		t.Fatalf("single primary probe failure aborted the wait: %v", err)
	}
}

func TestWaitForReplicaReadyWatchingNilPrimaryKeepsOldBehavior(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	follower := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{SourceHost: "primary-internal"}}
	err := uc.waitForReplicaReadyWatching(context.Background(), follower, "primary-internal", nil, 30*time.Millisecond)
	if err == nil || errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("error = %v, want plain timeout", err)
	}
}

// The loss window is elapsed time since the primary was last confirmed
// writable: a primary that never answers is lost no sooner than the window
// after the wait began, after more than one probe.
func TestWaitForReplicaReadyWatchingLossWindowIsElapsedTime(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	uc.primaryLossWindow = 50 * time.Millisecond
	primary := &flakyReadOnlyChecker{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: false}, failFor: -1}
	follower := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{SourceHost: "primary-internal"}}
	start := time.Now()
	err := uc.waitForReplicaReadyWatching(context.Background(), follower, "primary-internal", primary, 30*time.Second)
	if !errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("error = %v, want errActivePrimaryLost", err)
	}
	if took := time.Since(start); took < 50*time.Millisecond {
		t.Fatalf("lost after %s, before the 50ms window", took)
	}
	primary.mu.Lock()
	calls := primary.calls
	primary.mu.Unlock()
	if calls < 2 {
		t.Fatalf("primary probed %d times before it was declared lost", calls)
	}
}

// A primary that answers read_only=ON is not the primary: answering does
// not keep the update going.
func TestWaitForReplicaReadyWatchingReadOnlyPrimaryIsLost(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	// Long enough that a probe answers inside it under the race detector,
	// so the last probe it reports is the read-only answer.
	uc.tickInterval = 10 * time.Millisecond
	uc.primaryLossWindow = 300 * time.Millisecond
	primary := &testutil.FakeMySQL{ReadOnlyVal: true}
	follower := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{SourceHost: "primary-internal"}}
	err := uc.waitForReplicaReadyWatching(context.Background(), follower, "primary-internal", primary, 30*time.Second)
	if !errors.Is(err, errActivePrimaryLost) || !strings.Contains(err.Error(), "read_only=ON") {
		t.Fatalf("error = %v, want errActivePrimaryLost naming read_only=ON", err)
	}
}

func TestExecuteTargetsAbortsOldActiveWaitWhenNewPrimaryIsLost(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	uc.primaryLossWindow = 10 * time.Millisecond
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	sealed := &flakyReadOnlyChecker{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}}
	applyUpdate := func(_ context.Context, name string) error {
		if name == "primary" {
			// The old active restarts with its threads down while the
			// primary it was just handed to stops answering.
			active.ReplicaStatusVal = &mysql.ReplicaStatus{SourceHost: "sealed-internal"}
			sealed.mu.Lock()
			sealed.failFor = -1
			sealed.mu.Unlock()
		}
		return nil
	}

	done := make(chan error, 1)
	go func() {
		_, err := uc.ExecuteTargets(context.Background(),
			UpdateTarget{Name: "primary", Host: "primary-internal", Checker: active, Drifted: true},
			[]UpdateTarget{{Name: "sealed", Host: "sealed-internal", Checker: sealed, Promotable: true, ExpectedSource: "primary-internal"}},
			applyUpdate, nil)
		done <- err
	}()

	select {
	case err := <-done:
		if !errors.Is(err, errActivePrimaryLost) {
			t.Fatalf("ExecuteTargets() error = %v, want errActivePrimaryLost", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("old-active wait did not abort after the new primary was lost; failover stays suppressed for the 5m timeout")
	}
	if uc.IsUpdating() {
		t.Fatal("update lock still held after abort")
	}
}

// cancelOnCallChecker cancels the context during its first CheckReadOnly
// call and then does not answer until the loss window has passed, like a
// primary probe racing a shutdown.
type cancelOnCallChecker struct {
	*testutil.FakeMySQL
	cancel context.CancelFunc
	hold   time.Duration
}

func (c *cancelOnCallChecker) CheckReadOnly(context.Context) (bool, error) {
	c.cancel()
	time.Sleep(c.hold)
	return false, errors.New("dial tcp: connection refused")
}

func TestWaitForReplicaReadyWatchingReportsCancellationNotPrimaryLoss(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	uc.tickInterval = time.Millisecond
	uc.primaryLossWindow = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The cancellation lands on a probe that outlives the loss window.
	primary := &cancelOnCallChecker{FakeMySQL: &testutil.FakeMySQL{}, cancel: cancel, hold: 30 * time.Millisecond}
	follower := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{SourceHost: "primary-internal"}}
	err := uc.waitForReplicaReadyWatching(ctx, follower, "primary-internal", primary, 5*time.Second)
	if !errors.Is(err, context.Canceled) || errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("error = %v, want context.Canceled and not errActivePrimaryLost", err)
	}
}

// A-29: status.updatePhase only ever carries an API enum value. Every phase
// the updater stores (the snapshot copies Phase() verbatim) is one, and a
// finished update stores the empty phase itself rather than a Complete
// value the deferred reset clears later, so a snapshot taken between the
// last step and the reset has no updatePhase either.
func TestUpdateController_PhasesAreAPIEnumValues(t *testing.T) {
	enum := apiEnumValues(t, "UpdatePhase")
	logger := testutil.TestLogger()
	check := func(t *testing.T, uc *UpdateController, run func() error) {
		t.Helper()
		var phases []UpdatePhase
		uc.onPhase = func(p UpdatePhase) { phases = append(phases, p) }
		if err := run(); err != nil {
			t.Fatal(err)
		}
		if len(phases) == 0 || phases[len(phases)-1] != UpdatePhaseNone {
			t.Fatalf("phases = %v, want the update to end by storing no phase", phases)
		}
		for _, p := range phases[:len(phases)-1] {
			if !slices.Contains(enum, string(p)) {
				t.Errorf("phase %q is not in the status.updatePhase enum %v", p, enum)
			}
		}
	}
	t.Run("Execute", func(t *testing.T) {
		replica := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning: true, SQLRunning: true, SourceHost: "dc1", SecondsBehindSource: int64Ptr(0)}}
		uc := NewUpdateController(NewFailoverController(logger), logger)
		check(t, uc, func() error {
			return uc.Execute(context.Background(), "dc1", "dc2", replica, &testutil.FakeMySQL{ReadOnlyVal: false},
				func(context.Context, string) error { return nil })
		})
	})
	t.Run("ExecuteTargets", func(t *testing.T) {
		uc := NewUpdateController(NewFailoverController(logger), logger)
		follower := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
			IORunning: true, SQLRunning: true, SourceHost: "primary-internal"}}
		check(t, uc, func() error {
			_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}},
				[]UpdateTarget{{Name: "candidate", Checker: follower, Promotable: true, Drifted: true, ExpectedSource: "primary-internal"}},
				func(context.Context, string) error { return nil }, nil)
			return err
		})
	})
}

// K016: a follower whose Deployment is refused for its selector has no
// drift only because it cannot be updated. It is not taken as running the
// new template (no pod-readiness evidence is asked of it) and is never the
// handoff target, so the active is not fenced for it.
func TestUpdateController_ExecuteTargetsNeverHandsOffToSelectorRefusedFollower(t *testing.T) {
	logger := testutil.TestLogger()
	uc := NewUpdateController(NewFailoverController(logger), logger)
	active := &testutil.FakeMySQL{ReadOnlyVal: false}
	refused := &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
	probed := false
	promoted := false
	_, err := uc.ExecuteTargets(context.Background(), UpdateTarget{
		Name: "primary", Checker: active, Drifted: true,
	}, []UpdateTarget{
		{Name: "refused", Host: "refused-internal", Checker: refused, Promotable: true, SelectorRefused: true, ExpectedSource: "primary-internal",
			PodReady: func(context.Context) (PodReadiness, error) { probed = true; return PodReadiness{Ready: true}, nil }},
	}, func(context.Context, string) error { return nil }, func(string, string) { promoted = true })
	if err == nil || !strings.Contains(err.Error(), "WorkloadSelectorMismatch") {
		t.Fatalf("err = %v, want the selector refusal", err)
	}
	if promoted || !refused.ReadOnlyVal || slices.Contains(active.Calls, "SetSuperReadOnly(ON)") {
		t.Fatal("the active was handed off to a refused follower")
	}
	if probed {
		t.Fatal("a refused follower's pod was taken as evidence of the new template")
	}
	if got := sitesOnTemplate(UpdateTarget{Name: "a", SelectorRefused: true}, []UpdateTarget{{Name: "b"}, {Name: "c", SelectorRefused: true}}); len(got) != 1 || got[0].Name != "b" {
		t.Fatalf("sitesOnTemplate = %+v, want only b", got)
	}
}
