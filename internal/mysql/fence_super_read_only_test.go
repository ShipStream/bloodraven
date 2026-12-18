package mysql

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"syscall"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

const (
	fenceProbeQuery = "SELECT @@server_uuid, @@global.read_only, @@global.super_read_only"
	fenceLockWait   = "SET SESSION lock_wait_timeout = 2"
	fenceSet        = "SET GLOBAL super_read_only = ON"
)

// fenceLockWaitTimeout is the server's answer to a fence write that gave
// up behind a rotation at its lock wait.
var fenceLockWaitTimeout = &mysqldriver.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}

// runFenceOn runs FenceSuperReadOnly on a pinned connection of s, as the
// sidecar's LiveMysql does.
func runFenceOn(t *testing.T, s *mkServer, mode FenceMode) (FenceOutcome, error) {
	t.Helper()
	_, conn := s.conn(t)
	return FenceSuperReadOnly(context.Background(), conn, mode)
}

// The steps of §3.1 over each mode, both flags, a running rotation and
// a failed probe.
func TestFenceSuperReadOnly(t *testing.T) {
	writes := []string{fenceLockWait, fenceSet}
	for _, tc := range []struct {
		name      string
		mode      FenceMode
		ro, sro   bool
		rotating  []uint64
		probeFail bool
		want      FenceOutcomeKind
		wantErr   bool
		// wantWrites are the statements sent beside the reads.
		wantWrites []string
		wantSRO    bool
	}{
		{name: "fenced replica, precautionary", mode: FencePrecautionary, ro: true, sro: true, want: FenceAlreadyFenced, wantSRO: true},
		{name: "fenced replica, required", mode: FenceRequired, ro: true, sro: true, want: FenceAlreadyFenced, wantSRO: true},
		{name: "fenced replica rotating", mode: FenceRequired, ro: true, sro: true, rotating: []uint64{7}, want: FenceAlreadyFenced, wantSRO: true},
		{name: "replica fence down, precautionary", mode: FencePrecautionary, ro: true, want: FenceRaised, wantWrites: writes, wantSRO: true},
		{name: "replica fence down, required", mode: FenceRequired, ro: true, want: FenceRaised, wantWrites: writes, wantSRO: true},
		// M27: a read-only server is never written to, nor killed for it,
		// while a rotation runs, in either mode.
		{name: "replica rotating, precautionary", mode: FencePrecautionary, ro: true, rotating: []uint64{7, 9}, want: FenceDeferredRotation},
		{name: "replica rotating, required", mode: FenceRequired, ro: true, rotating: []uint64{7}, want: FenceDeferredRotation},
		{name: "writable, precautionary", mode: FencePrecautionary, want: FenceRaised, wantWrites: writes, wantSRO: true},
		{name: "writable, required", mode: FenceRequired, want: FenceRaised, wantWrites: writes, wantSRO: true},
		// M25: a writable server is always written to, rotation or not.
		{name: "writable rotating, precautionary", mode: FencePrecautionary, rotating: []uint64{7}, want: FenceRaised, wantWrites: writes, wantSRO: true},
		{name: "writable rotating, required", mode: FenceRequired, rotating: []uint64{7}, want: FenceRaised, wantWrites: writes, wantSRO: true},
		// A failed probe: a safety net sends nothing, a required fence
		// sends the bounded write anyway.
		{name: "probe failed, precautionary", mode: FencePrecautionary, probeFail: true, want: FenceProbeFailed, wantErr: true},
		{name: "probe failed, required, write lands", mode: FenceRequired, probeFail: true, want: FenceRaised, wantWrites: writes, wantSRO: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.readOnly, s.superReadOnly, s.rotating = tc.ro, tc.sro, tc.rotating
			if tc.probeFail {
				s.fail = func(stmt string) error {
					if stmt == fenceProbeQuery {
						return errors.New("probe: connection reset")
					}
					return nil
				}
			}
			out, err := runFenceOn(t, s, tc.mode)
			if out.Kind != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("outcome = %+v, %v; want %s (error %v)", out, err, tc.want, tc.wantErr)
			}
			if got := s.writes(); !slices.Equal(got, tc.wantWrites) {
				t.Fatalf("statements sent = %q, want %q", got, tc.wantWrites)
			}
			if out.Sent != (len(tc.wantWrites) > 0) {
				t.Fatalf("Sent = %v with statements %q", out.Sent, s.writes())
			}
			if s.superReadOnly != tc.wantSRO {
				t.Fatalf("super_read_only = %v, want %v", s.superReadOnly, tc.wantSRO)
			}
			if out.Fenced() != (tc.want == FenceAlreadyFenced || tc.want == FenceRaised) {
				t.Fatalf("Fenced() = %v for %s", out.Fenced(), out.Kind)
			}
			if !tc.probeFail {
				if !out.Probed || out.ServerUUID != mkUUID || out.ReadOnly != tc.ro || out.SuperReadOnly != tc.sro || !slices.Equal(out.RotationSessions, tc.rotating) {
					t.Fatalf("outcome = %+v, want the probe's flags and sessions", out)
				}
			}
			// The pattern is passed as a parameter, never quoted.
			if !tc.probeFail && s.patternArg != keyRotationStatementPattern {
				t.Fatalf("rotation pattern argument = %v", s.patternArg)
			}
		})
	}
}

// A write is never left on a pooled session: the pinned connection is
// discarded after any SET, and only then.
func TestFenceSuperReadOnlyDiscardsTheSession(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ro, sro     bool
		rotating    []uint64
		wantDiscard bool
	}{
		{"raised", true, false, nil, true},
		{"already fenced", true, true, nil, false},
		{"deferred", true, false, []uint64{3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.readOnly, s.superReadOnly, s.rotating = tc.ro, tc.sro, tc.rotating
			db, conn := s.conn(t)
			if _, err := FenceSuperReadOnly(context.Background(), conn, FenceRequired); err != nil {
				t.Fatal(err)
			}
			_ = conn.Close()
			if got := s.connsClosed == 1; got != tc.wantDiscard {
				t.Fatalf("connections closed = %d, want discarded %v", s.connsClosed, tc.wantDiscard)
			}
			_ = db
		})
	}
}

// The lock wait is shortened on the session before the SET, and nothing
// else is sent when shortening it fails: an unbounded SET could queue
// behind a rotation for its whole length.
func TestFenceSuperReadOnlyLockWaitFirst(t *testing.T) {
	s := newMKServer()
	s.superReadOnly = false
	s.fail = func(stmt string) error {
		if stmt == fenceLockWait {
			return errors.New("connection reset")
		}
		return nil
	}
	out, err := runFenceOn(t, s, FenceRequired)
	if out.Kind != FenceAmbiguous || err == nil || !errors.Is(err, ErrFenceNotSent) {
		t.Fatalf("outcome = %+v, %v", out, err)
	}
	if out.Sent {
		t.Fatalf("outcome = %+v: Sent although SET GLOBAL super_read_only was never sent", out)
	}
	if got := s.writes(); !slices.Equal(got, []string{fenceLockWait}) {
		t.Fatalf("statements = %q: the SET was sent without its lock wait", got)
	}
}

// The rotation listing can fail after the flags were read (a statement
// timeout on a busy server, a regexp limit hit by one session's INFO).
// The flags still decide: a writable server is always sent the bounded
// write and reported writable; a read-only one gets nothing from a safety
// net (which retries) and the bounded write from a required fence, which
// cannot wait.
func TestFenceSuperReadOnlyRotationListingFails(t *testing.T) {
	listingFails := func(stmt string) error {
		if strings.Contains(stmt, "information_schema.PROCESSLIST") {
			return errors.New("Error 3699: Timeout exceeded in regular expression match")
		}
		return nil
	}
	writes := []string{fenceLockWait, fenceSet}
	for _, tc := range []struct {
		name       string
		mode       FenceMode
		ro, sro    bool
		want       FenceOutcomeKind
		wantErr    bool
		wantWrites []string
	}{
		{name: "writable, precautionary", mode: FencePrecautionary, want: FenceRaised, wantWrites: writes},
		{name: "writable, required", mode: FenceRequired, want: FenceRaised, wantWrites: writes},
		{name: "fenced, precautionary", mode: FencePrecautionary, ro: true, sro: true, want: FenceAlreadyFenced},
		{name: "read-only, precautionary", mode: FencePrecautionary, ro: true, want: FenceProbeFailed, wantErr: true},
		{name: "read-only, required", mode: FenceRequired, ro: true, want: FenceRaised, wantWrites: writes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.readOnly, s.superReadOnly = tc.ro, tc.sro
			s.fail = listingFails
			out, err := runFenceOn(t, s, tc.mode)
			if out.Kind != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("outcome = %+v, %v; want %s (error %v)", out, err, tc.want, tc.wantErr)
			}
			if got := s.writes(); !slices.Equal(got, tc.wantWrites) {
				t.Fatalf("statements sent = %q, want %q", got, tc.wantWrites)
			}
			if !out.Probed || out.ReadOnly != tc.ro || out.SuperReadOnly != tc.sro || !out.RotationsUnknown {
				t.Fatalf("outcome = %+v: want the flags read and the rotations unknown", out)
			}
		})
	}
	t.Run("writable, write times out with the rotations unknown", func(t *testing.T) {
		// The 1205 cannot be put on a rotation: Ambiguous, and the
		// caller's kill path, as for any unconfirmed write.
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.fail = func(stmt string) error {
			if stmt == fenceSet {
				return fenceLockWaitTimeout
			}
			return listingFails(stmt)
		}
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceAmbiguous || err == nil || !out.Sent || out.ReadOnly || !out.RotationsUnknown {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
}

// Error 1205: the write gave up behind a rotation.
func TestFenceSuperReadOnlyLockWaitTimeout(t *testing.T) {
	timeout := func(stmt string) error {
		if stmt == fenceSet {
			return fenceLockWaitTimeout
		}
		return nil
	}
	t.Run("writable server behind a listed rotation", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly, s.rotating = false, false, []uint64{7}
		s.fail = timeout
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceTimedOutBehindRotation || err == nil || !isLockWaitTimeout(err) || out.ReadOnly || !slices.Equal(out.RotationSessions, []uint64{7}) {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
		if s.superReadOnly {
			t.Fatal("the fence reads ON after a write that gave up")
		}
	})
	t.Run("rotation started after the probe on a writable server", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.onExec = func(_ context.Context, stmt string) {
			if stmt == fenceSet {
				s.mu.Lock()
				s.rotating = []uint64{11}
				s.mu.Unlock()
			}
		}
		s.fail = timeout
		out, err := runFenceOn(t, s, FencePrecautionary)
		if out.Kind != FenceTimedOutBehindRotation || err == nil || !slices.Equal(out.RotationSessions, []uint64{11}) {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
	t.Run("rotation started after the probe on a read-only server", func(t *testing.T) {
		// The write was sent and gave up; the server is read-only and
		// rotating, so this is a deferral, never a kill.
		s := newMKServer()
		s.readOnly, s.superReadOnly = true, false
		s.onExec = func(_ context.Context, stmt string) {
			if stmt == fenceSet {
				s.mu.Lock()
				s.rotating = []uint64{11}
				s.mu.Unlock()
			}
		}
		s.fail = timeout
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceDeferredRotation || err != nil || !out.Sent || !out.ReadOnly || !slices.Equal(out.RotationSessions, []uint64{11}) {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
	t.Run("lock wait timeout with no rotation", func(t *testing.T) {
		// Something else held the global read lock (a backup's FLUSH
		// TABLES WITH READ LOCK): not a rotation, so not deferred.
		s := newMKServer()
		s.readOnly, s.superReadOnly = true, false
		s.fail = timeout
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceAmbiguous || err == nil {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
}

// A write whose answer was lost: confirmed by the read-back on the same
// session, or ambiguous.
func TestFenceSuperReadOnlyReadBack(t *testing.T) {
	t.Run("error but landed", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.failAfter = func(stmt string) error {
			if stmt == fenceSet {
				return errors.New("read: connection reset by peer")
			}
			return nil
		}
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceRaised || err != nil || out.WriteErr == nil {
			t.Fatalf("outcome = %+v, %v: want raised, with the write's error kept", out, err)
		}
	})
	t.Run("error and not landed", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.fail = func(stmt string) error {
			if stmt == fenceSet {
				return errors.New("Access denied; you need the SUPER or SYSTEM_VARIABLES_ADMIN privilege")
			}
			return nil
		}
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceAmbiguous || err == nil || !strings.Contains(err.Error(), "Access denied") {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
	t.Run("read-back fails after an acknowledged SET", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.fail = func(stmt string) error {
			if stmt == "SELECT @@super_read_only" {
				return errors.New("connection reset")
			}
			return nil
		}
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceRaised || err != nil || out.WriteErr != nil {
			t.Fatalf("outcome = %+v, %v: the server acknowledged the SET", out, err)
		}
	})
	t.Run("read-back reads OFF after an acknowledged SET", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		s.failAfter = func(stmt string) error {
			if stmt == fenceSet {
				s.superReadOnly = false // cleared again meanwhile
			}
			return nil
		}
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceAmbiguous || err == nil {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
	t.Run("required, probe and write both refused", func(t *testing.T) {
		// The caller tells a refused connection (a booting mysqld) from a
		// hung one by the error, so both errors are kept.
		s := newMKServer()
		refused := &mysqldriver.MySQLError{Number: 2003, Message: "refused"}
		s.fail = func(stmt string) error {
			if stmt == fenceProbeQuery {
				return errors.Join(refused, syscall.ECONNREFUSED)
			}
			if stmt == fenceSet {
				return syscall.ECONNREFUSED
			}
			return nil
		}
		s.readOnly, s.superReadOnly = false, false
		out, err := runFenceOn(t, s, FenceRequired)
		if out.Kind != FenceProbeFailed || !out.Sent || !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
	t.Run("ctx cancelled", func(t *testing.T) {
		s := newMKServer()
		s.readOnly, s.superReadOnly = false, false
		_, conn := s.conn(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		out, err := FenceSuperReadOnly(ctx, conn, FencePrecautionary)
		if out.Kind != FenceProbeFailed || out.Sent || !errors.Is(err, context.Canceled) {
			t.Fatalf("outcome = %+v, %v", out, err)
		}
	})
}

// RunningKeyRotations lists any session's rotation but this one's: the
// fence reads sessions of other users (the operator, an administrator),
// which needs PROCESS; it does not filter by user.
func TestRunningKeyRotationsListsOtherSessions(t *testing.T) {
	s := newMKServer()
	s.rotating = []uint64{41, 42}
	db, _ := s.conn(t)
	got, err := RunningKeyRotations(context.Background(), db)
	if err != nil || !slices.Equal(got, []uint64{41, 42}) {
		t.Fatalf("RunningKeyRotations = %v, %v", got, err)
	}
	var q string
	for _, st := range s.statements() {
		if strings.Contains(st, "PROCESSLIST") {
			q = st
		}
	}
	if !strings.Contains(q, "ID <> CONNECTION_ID()") || strings.Contains(strings.ToUpper(q), "USER") {
		t.Fatalf("the rotation query %q must exclude only its own session, never filter by user", q)
	}
	var _ RowsQuerier = (*sql.DB)(nil)
	var _ RowsQuerier = (*sql.Conn)(nil)
}
