package controller

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// trackingMock records which methods were called and in what order.
type trackingMock struct {
	mu       sync.Mutex
	calls    []string
	readOnly bool
	drainErr error
	fenceErr error
	// checkErr fails CheckReadOnly: an old primary that does not answer.
	checkErr     error
	gtidExecuted string
	// flushFn, when set, is FlushBinaryLogs' body (run without the lock).
	flushFn func(ctx context.Context) error
}

func (t *trackingMock) record(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls = append(t.calls, name)
}

func (t *trackingMock) getCalls() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, len(t.calls))
	copy(out, t.calls)
	return out
}

func (t *trackingMock) CheckReadOnly(_ context.Context) (bool, error) {
	t.record("CheckReadOnly")
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readOnly, t.checkErr
}

func (t *trackingMock) Promote(_ context.Context) error {
	t.record("Promote")
	return nil
}

func (t *trackingMock) Close() error { return nil }

func (t *trackingMock) SetSuperReadOnly(_ context.Context, on bool) error {
	if on {
		t.record("SetSuperReadOnly(ON)")
	} else {
		t.record("SetSuperReadOnly(OFF)")
	}
	t.mu.Lock()
	err := t.fenceErr
	t.mu.Unlock()
	return err
}

func (t *trackingMock) KillAppConnections(_ context.Context) (int, error) {
	t.record("KillAppConnections")
	return 0, nil
}

func (t *trackingMock) StopReplica(_ context.Context) error {
	t.record("StopReplica")
	return nil
}

func (t *trackingMock) ResetReplicaAll(_ context.Context) error {
	t.record("ResetReplicaAll")
	return nil
}

func (t *trackingMock) SetReadOnly(_ context.Context, on bool) error {
	if on {
		t.record("SetReadOnly(ON)")
	} else {
		t.record("SetReadOnly(OFF)")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.readOnly = on
	return nil
}

func (t *trackingMock) ShowReplicaStatus(_ context.Context) (*mysql.ReplicaStatus, error) {
	t.record("ShowReplicaStatus")
	return nil, nil
}

func (t *trackingMock) ChangeReplicationSource(_ context.Context, _ mysql.ReplicationSourceOpts) error {
	t.record("ChangeReplicationSource")
	return nil
}

func (t *trackingMock) StartReplica(_ context.Context) error {
	t.record("StartReplica")
	return nil
}

func (t *trackingMock) WaitForRelayLogDrain(_ context.Context, _ time.Duration) error {
	t.record("WaitForRelayLogDrain")
	t.mu.Lock()
	err := t.drainErr
	t.mu.Unlock()
	return err
}

func (t *trackingMock) EnsureClonePlugin(_ context.Context) error {
	t.record("EnsureClonePlugin")
	return nil
}

func (t *trackingMock) SetCloneDonorList(_ context.Context, donor string) error {
	t.record("SetCloneDonorList")
	return nil
}

func (t *trackingMock) RotateBinaryLog(ctx context.Context) (string, error) {
	return "binlog.000002", t.FlushBinaryLogs(ctx)
}

func (t *trackingMock) FlushBinaryLogs(ctx context.Context) error {
	t.record("FlushBinaryLogs")
	t.mu.Lock()
	fn := t.flushFn
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (t *trackingMock) GetGtidExecuted(_ context.Context) (string, error) {
	t.record("GetGtidExecuted")
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.gtidExecuted, nil
}

func (t *trackingMock) CloneStatus(_ context.Context) (*mysql.CloneStatus, error) {
	return nil, nil
}

// PinSession returns a Session over this fake's own methods.
func (t *trackingMock) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(t), nil
}

func (t *trackingMock) EnsurePartialRevokes(_ context.Context) error { return nil }

func (t *trackingMock) CloneInstance(_ context.Context, _, _, _ string, _ bool, _ int) error {
	t.record("CloneInstance")
	return nil
}

func TestFailoverExecute_FullSequence(t *testing.T) {
	candidate := &trackingMock{readOnly: true, gtidExecuted: "uuid1:1-10"}
	oldPrimary := &trackingMock{}
	fc := NewFailoverController(testLogger())

	promotionGtid, err := fc.Execute(context.Background(), candidate, oldPrimary, "site1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if promotionGtid != "uuid1:1-10" {
		t.Errorf("promotionGtid: got %q, want %q", promotionGtid, "uuid1:1-10")
	}

	// Verify the old primary's read_only was probed, then it was fenced,
	// its connections killed and its fenced GTID set read for the
	// catch-up gate.
	opCalls := oldPrimary.getCalls()
	opExpected := []string{"CheckReadOnly", "SetSuperReadOnly(ON)", "CheckReadOnly", "KillAppConnections", "GetGtidExecuted"}
	if len(opCalls) != len(opExpected) {
		t.Fatalf("old primary calls: got %v, want %v", opCalls, opExpected)
	}
	for i, want := range opExpected {
		if opCalls[i] != want {
			t.Errorf("old primary call[%d]: got %q, want %q", i, opCalls[i], want)
		}
	}

	// Verify candidate sequence: catch-up check -> drain -> stop -> reset -> getGtid -> rotate the binary log -> clear super_read_only -> set read_only=0.
	candCalls := candidate.getCalls()
	expected := []string{"GetGtidExecuted", "WaitForRelayLogDrain", "StopReplica", "ResetReplicaAll", "GetGtidExecuted", "FlushBinaryLogs", "SetSuperReadOnly(OFF)", "SetReadOnly(OFF)", "CheckReadOnly"}
	if len(candCalls) != len(expected) {
		t.Fatalf("candidate calls: got %v, want %v", candCalls, expected)
	}
	for i, want := range expected {
		if candCalls[i] != want {
			t.Errorf("candidate call[%d]: got %q, want %q", i, candCalls[i], want)
		}
	}

	// Verify candidate is now writable.
	candidate.mu.Lock()
	ro := candidate.readOnly
	candidate.mu.Unlock()
	if ro {
		t.Error("candidate should be writable after promotion")
	}
}

func TestFailoverExecute_OldPrimaryNil(t *testing.T) {
	candidate := &trackingMock{readOnly: true}
	fc := NewFailoverController(testLogger())

	_, err := fc.Execute(context.Background(), candidate, nil, "site1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should still complete promotion without fencing.
	candCalls := candidate.getCalls()
	expected := []string{"WaitForRelayLogDrain", "StopReplica", "ResetReplicaAll", "GetGtidExecuted", "FlushBinaryLogs", "SetSuperReadOnly(OFF)", "SetReadOnly(OFF)", "CheckReadOnly"}
	if len(candCalls) != len(expected) {
		t.Fatalf("candidate calls: got %v, want %v", candCalls, expected)
	}
	for i, want := range expected {
		if candCalls[i] != want {
			t.Errorf("candidate call[%d]: got %q, want %q", i, candCalls[i], want)
		}
	}
}

func TestFailoverExecute_DrainTimeout(t *testing.T) {
	candidate := &trackingMock{
		readOnly: true,
		drainErr: errors.New("relay log drain timed out"),
	}
	oldPrimary := &trackingMock{}
	fc := NewFailoverController(testLogger())

	// Should still succeed despite drain timeout.
	_, err := fc.Execute(context.Background(), candidate, oldPrimary, "site1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify promotion still happened.
	candCalls := candidate.getCalls()
	// The promotion ends with its confirmation read on the same pinned
	// connection.
	if len(candCalls) != 9 {
		t.Fatalf("expected 9 calls, got %v", candCalls)
	}
	if candCalls[7] != "SetReadOnly(OFF)" || candCalls[8] != "CheckReadOnly" {
		t.Errorf("last calls should be SetReadOnly(OFF), CheckReadOnly, got %q", candCalls[7:])
	}
}

func TestFailoverExecute_FenceError(t *testing.T) {
	candidate := &trackingMock{readOnly: true}
	unreachable := errors.New("connection refused")
	oldPrimary := &trackingMock{fenceErr: unreachable, checkErr: unreachable}
	fc := NewFailoverController(testLogger())

	// An unreachable old primary is not waited for: promotion proceeds.
	_, err := fc.Execute(context.Background(), candidate, oldPrimary, "site1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	candCalls := candidate.getCalls()
	if len(candCalls) != 8 {
		t.Fatalf("expected 8 calls, got %v", candCalls)
	}
	// Nothing but the probe and the fence, sent best effort: an unfenced
	// old primary keeps its connections (it would only take them back).
	if got, want := oldPrimary.getCalls(), []string{"CheckReadOnly", "SetSuperReadOnly(ON)"}; !slices.Equal(got, want) {
		t.Fatalf("old primary calls: got %v, want %v", got, want)
	}
}
