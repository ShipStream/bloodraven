package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// V21, V22, V23: the release of an operation's own fence names the old
// primary in every emergency line, never mistakes a failed probe for
// another server, and never unfences without the evidence it compares.

// releaseProbeFails fails its first fails ProbeIdentity calls (every call
// when fails is negative), and every GTID read when gtidErr is set.
type releaseProbeFails struct {
	*mockMySQL
	fails   atomic.Int32
	gtidErr error
}

func (r *releaseProbeFails) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if n := r.fails.Load(); n != 0 {
		r.fails.Add(-1)
		return mysql.IdentityProbe{}, errors.New("i/o timeout")
	}
	return r.mockMySQL.ProbeIdentity(ctx)
}

func (r *releaseProbeFails) GetGtidExecuted(ctx context.Context) (string, error) {
	if r.gtidErr != nil {
		return "", r.gtidErr
	}
	return r.mockMySQL.GetGtidExecuted(ctx)
}

func (r *releaseProbeFails) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(r), nil
}

func fencedOld(host string) sessionIdentity {
	return sessionIdentity{probe: mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: host}, identified: true, sroKnown: true}
}

func releaseLogged() (*FailoverController, *bytes.Buffer) {
	var logs bytes.Buffer
	return NewFailoverController(slog.New(slog.NewTextHandler(&logs, nil))), &logs
}

// V22: an identity read that keeps failing is no evidence of another
// server: the release logs the unfence failure with the probe error, and
// unfences nothing.
func TestReleaseFence_ProbeFailureLogsUnfenceFailedNotAnotherServer(t *testing.T) {
	src := &releaseProbeFails{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpFenced}}
	src.fails.Store(-1)
	fc, logs := releaseLogged()
	err := fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", src, fencedOld("mysql-dc1-a"),
		mysql.GTIDSet{}, errors.New("refused"), nil)
	if err == nil || strings.Contains(err.Error(), "another server") {
		t.Fatalf("err = %v, want the unfence failure, not another server", err)
	}
	if strings.Contains(logs.String(), "now reaches another server") {
		t.Fatalf("a failed probe was logged as another server:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), `msg="emergency failover: unfence failed: old primary may be left read-only"`) ||
		!strings.Contains(logs.String(), "i/o timeout") {
		t.Fatalf("no unfence-failed line with the probe error:\n%s", logs.String())
	}
	if !src.mockMySQL.superReadOnly {
		t.Fatal("the source was unfenced without being identified")
	}
}

// V22: a probe that fails once is read again within the rollback budget.
func TestReleaseFence_ProbeRetriedWithinTheBudget(t *testing.T) {
	src := &releaseProbeFails{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpFenced}}
	src.fails.Store(1)
	fc, _ := releaseLogged()
	cause := errors.New("refused")
	if err := fc.releaseFence(context.Background(), 5*time.Second, emergencyFenceRelease, "dc2", "dc1", src, fencedOld("mysql-dc1-a"),
		mysql.GTIDSet{}, cause, nil); err != cause {
		t.Fatalf("err = %v, want the cause (released after the retried probe)", err)
	}
	if src.mockMySQL.readOnly {
		t.Fatal("the source was not released")
	}
}

// V23: the release compares the source's GTID set with what it held; a
// read that fails leaves the source fenced (the re-assert decides later).
func TestReleaseFence_GTIDReadFailureLeavesFenced(t *testing.T) {
	src := &releaseProbeFails{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpFenced},
		gtidErr: errors.New("lost connection")}
	held, _ := mysql.ParseGTIDSet(catchUpFenced)
	fc, logs := releaseLogged()
	err := fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", src, fencedOld("mysql-dc1-a"),
		held, errors.New("refused"), nil)
	if err == nil || !strings.Contains(err.Error(), "unfence failed") {
		t.Fatalf("err = %v, want the unfence failure", err)
	}
	if !src.mockMySQL.superReadOnly || !src.mockMySQL.readOnly {
		t.Fatal("the source was unfenced without its GTID set compared")
	}
	if !strings.Contains(logs.String(), "lost connection") {
		t.Fatalf("the GTID read error is not logged:\n%s", logs.String())
	}
}

// V21: every emergency release line names the old primary.
func TestReleaseFence_EmergencyLinesNameTheOldPrimary(t *testing.T) {
	src := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpFenced}
	fc, logs := releaseLogged()
	if err := fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", src, fencedOld("mysql-dc1-a"),
		mysql.GTIDSet{}, errors.New("refused"), nil); err == nil {
		t.Fatal("setup: no error")
	}
	line := logLine(t, logs.String(), "emergency failover aborted; old primary unfenced")
	if !strings.Contains(line, "oldPrimary=dc1") {
		t.Fatalf("release line without oldPrimary: %s", line)
	}
	// The other outcomes: restarted (read_only without super_read_only)
	// and a source that lost transactions it held.
	held, _ := mysql.ParseGTIDSet(catchUpFenced)
	for _, tc := range []struct {
		msg string
		src *mockMySQL
	}{
		{"emergency failover: old primary left read-only: it restarted during the failover",
			&mockMySQL{readOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpFenced}},
		{"emergency failover: old primary left read-only: it no longer holds transactions it held at the fence",
			&mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a", gtidExecuted: catchUpBehind}},
	} {
		fc, logs := releaseLogged()
		_ = fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", tc.src, fencedOld("mysql-dc1-a"),
			held, errors.New("refused"), nil)
		if line := logLine(t, logs.String(), tc.msg); !strings.Contains(line, "oldPrimary=dc1") {
			t.Errorf("release line without oldPrimary: %s", line)
		}
	}
}

// V23: a handoff whose source cannot be identified (the identity read
// fails) is refused before the source is fenced: a release could not tell
// the fenced server from a replacement later.
func TestHandoff_UnidentifiedSourceRefusedBeforeFence(t *testing.T) {
	src := &releaseProbeFails{mockMySQL: &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: handoffUUID + ":1-100"}}
	src.fails.Store(-1)
	candidate := handoffCandidate(handoffUUID + ":1-100")
	_, err := NewFailoverController(testutil.TestLogger()).ExecuteHandoff(context.Background(), candidate.Checker(), src, "dc2",
		HandoffOptions{PreFenceCatchUp: time.Second, CatchUp: time.Second, PollInterval: time.Millisecond})
	if err == nil {
		t.Fatal("handoff from an unidentified source went ahead")
	}
	if src.mockMySQL.superReadOnly {
		t.Fatal("the unidentified source was fenced")
	}
	if st := candidate.State(); !st.ReadOnly {
		t.Fatal("the candidate was promoted")
	}
}
