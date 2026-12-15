package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func mkKey(uuid string, id int) string {
	return InnoDBMasterKeyPrefix + uuid + "-" + string(rune('0'+id))
}

func runRotate(t *testing.T, s *mkServer, ctx context.Context, baseline []string) (FollowerKeyRotationResult, error, func() bool) {
	t.Helper()
	db, conn := s.conn(t)
	res, err := rotateFollowerInnoDBMasterKey(ctx, conn, db, baseline)
	return res, err, func() bool { return connDiscarded(s, conn) }
}

// The rotation under a lifted fence, as the operator runs it on a fenced
// replica: binary logging off, super_read_only lifted for the statement
// only and set back ON right after it.
var mkRotateUnderFence = []string{
	mkDisableLogging,
	"SET GLOBAL super_read_only = OFF",
	followerKeyRotation.sql,
	"SET GLOBAL super_read_only = ON",
}

func TestInnoDBMasterKeysNotIn(t *testing.T) {
	own1, own2, own10 := mkKey(mkUUID, 1), mkKey(mkUUID, 2), InnoDBMasterKeyPrefix+mkUUID+"-10"
	other := mkKey(mkOtherUUID, 9)
	for _, tc := range []struct {
		name     string
		ids      []string
		uuid     string
		baseline []string
		want     []string
	}{
		{"nothing new", []string{own1}, mkUUID, []string{own1}, nil},
		{"one new", []string{own1, own2}, mkUUID, []string{own1}, []string{own2}},
		// A set difference: an id below the baseline's highest one is
		// new too (a clone recipient continues another sequence).
		{"lower id not in baseline", []string{own1, own10}, mkUUID, []string{own10}, []string{own1}},
		{"another identity's key is not proof", []string{own1, other}, mkUUID, []string{own1}, nil},
		{"any identity with no uuid", []string{own1, other}, "", []string{own1}, []string{other}},
		{"empty baseline", []string{own2, own1}, mkUUID, nil, []string{own1, own2}},
		{"binlog keys never count", []string{"MySQLReplicationKey_" + mkUUID + "_2"}, "", nil, nil},
		{"duplicates collapse", []string{own2, own2}, mkUUID, nil, []string{own2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := InnoDBMasterKeysNotIn(tc.ids, tc.uuid, tc.baseline); !slices.Equal(got, tc.want) {
				t.Fatalf("InnoDBMasterKeysNotIn = %q, want %q", got, tc.want)
			}
		})
	}
}

// A fenced replica whose keys are all in the baseline is rotated under a
// lifted fence, the fence comes back, and the new key is the proof. A
// second call finds it and settles without writing anything.
func TestRotateFollowerInnoDBMasterKey_LiftRotateRestore(t *testing.T) {
	s := newMKServer()
	s.ownKeys = 1
	baseline := []string{mkKey(mkUUID, 1)}
	res, err, discarded := runRotate(t, s, context.Background(), baseline)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Rotated || res.AlreadyRotated || res.Settled || res.RotationRunning || !res.FenceLifted || !res.FenceRestored ||
		res.Created || !slices.Equal(res.NewKeys, []string{mkKey(mkUUID, 2)}) || res.ServerUUID != mkUUID || res.SessionID == 0 {
		t.Fatalf("result = %+v", res)
	}
	if got := s.writes(); !slices.Equal(got, mkRotateUnderFence) {
		t.Fatalf("statements = %q, want %q", got, mkRotateUnderFence)
	}
	if !s.superReadOnly || !s.readOnly || !discarded() {
		t.Fatalf("server ro=%v sro=%v; the session at sql_log_bin=0 must not go back to the pool", s.readOnly, s.superReadOnly)
	}
	if s.patternArg != keyRotationStatementPattern {
		t.Errorf("running-rotation check pattern = %v", s.patternArg)
	}

	s2 := s
	s2.log = nil
	again, err, _ := runRotate(t, s2, context.Background(), baseline)
	if err != nil || !again.AlreadyRotated || !again.Settled || again.Rotated || again.FenceLifted || again.FenceRestored ||
		!slices.Equal(again.NewKeys, []string{mkKey(mkUUID, 2)}) {
		t.Fatalf("second call = %+v, %v; want already rotated and settled", again, err)
	}
	if got := s2.writes(); len(got) != 0 {
		t.Fatalf("second call wrote %q, want nothing", got)
	}
}

// A replica the sidecar's safety net has not fenced yet (read_only=ON,
// super_read_only=OFF) is rotated without a lift and fenced afterwards
// anyway: the rotation must not leave it unfenced (#393).
func TestRotateFollowerInnoDBMasterKey_FenceFoundDownIsRaised(t *testing.T) {
	s := newMKServer()
	s.superReadOnly = false
	res, err, _ := runRotate(t, s, context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Rotated || res.FenceLifted || !res.FenceRestored || !s.superReadOnly {
		t.Fatalf("result = %+v, sro=%v", res, s.superReadOnly)
	}
	want := []string{mkDisableLogging, followerKeyRotation.sql, "SET GLOBAL super_read_only = ON"}
	if got := s.writes(); !slices.Equal(got, want) {
		t.Fatalf("statements = %q, want %q", got, want)
	}
}

// Already rotated (an earlier call, a sidecar, a crash after the ALTER)
// on a replica left at super_read_only=OFF: no rotation, the fence is
// raised on a session with a short lock wait, and the site is settled.
func TestRotateFollowerInnoDBMasterKey_AlreadyRotatedFenceDown(t *testing.T) {
	s := newMKServer()
	s.ownKeys, s.superReadOnly = 2, false
	res, err, discarded := runRotate(t, s, context.Background(), []string{mkKey(mkUUID, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if !res.AlreadyRotated || !res.Settled || !res.FenceRestored || res.FenceLifted || res.Rotated || res.Duration != 0 {
		t.Fatalf("result = %+v", res)
	}
	want := []string{"SET SESSION lock_wait_timeout = 2", "SET GLOBAL super_read_only = ON"}
	if got := s.writes(); !slices.Equal(got, want) || !s.superReadOnly || !discarded() {
		t.Fatalf("statements = %q, sro=%v, want %q", got, s.superReadOnly, want)
	}
}

// A rotation running on the server (any actor) is reported and nothing is
// written, also when the fence is down: a SET GLOBAL super_read_only=ON
// would wait behind it for the global read lock.
func TestRotateFollowerInnoDBMasterKey_RotationRunningWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ownKeys int64
		sro     bool
	}{
		{"before its key exists, fence down", 1, false},
		{"its key already stored, fence down", 2, false},
		{"fenced", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.ownKeys, s.superReadOnly, s.rotating = tc.ownKeys, tc.sro, []uint64{41}
			res, err, _ := runRotate(t, s, context.Background(), []string{mkKey(mkUUID, 1)})
			if err != nil || !res.RotationRunning || res.Settled || res.Rotated || res.AlreadyRotated ||
				!slices.Equal(res.RunningSessions, []uint64{41}) {
				t.Fatalf("result = %+v, %v", res, err)
			}
			if got := s.writes(); len(got) != 0 {
				t.Fatalf("statements = %q, want none", got)
			}
		})
	}
}

func TestRotateFollowerInnoDBMasterKey_Refusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*mkServer)
		wantErr error
	}{
		{"writable server", func(s *mkServer) { s.readOnly, s.superReadOnly = false, false }, ErrFollowerWritable},
		{"writable server already rotated", func(s *mkServer) { s.readOnly, s.superReadOnly, s.ownKeys = false, false, 2 }, ErrFollowerWritable},
		{"sealed keyring", func(s *mkServer) { s.keyringReadOnly = "Yes" }, ErrKeyringSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.ownKeys = 1
			tc.mutate(s)
			res, err, _ := runRotate(t, s, context.Background(), []string{mkKey(mkUUID, 1)})
			if !errors.Is(err, tc.wantErr) || res.Rotated || res.Settled || res.FenceLifted {
				t.Fatalf("result = %+v, %v; want %v", res, err, tc.wantErr)
			}
			if got := s.writes(); len(got) != 0 {
				t.Fatalf("statements = %q, want none", got)
			}
		})
	}
}

// ERROR 1290 from the rotation: the sidecar's safety net raised the fence
// between the lift and the statement. Nothing rotated; the fence is
// restored (it is ON already) and the caller retries soon.
func TestRotateFollowerInnoDBMasterKey_FenceRaisedDuringRotation(t *testing.T) {
	s := newMKServer()
	s.onExec = func(_ context.Context, stmt string) {
		if stmt == followerKeyRotation.sql {
			s.mu.Lock()
			s.superReadOnly = true
			s.mu.Unlock()
		}
	}
	res, err, _ := runRotate(t, s, context.Background(), nil)
	if !errors.Is(err, ErrFenceRaisedDuringRotation) || errors.Is(err, ErrFenceNotRestored) || !strings.Contains(err.Error(), "1290") {
		t.Fatalf("err = %v, want ErrFenceRaisedDuringRotation", err)
	}
	if res.Rotated || !res.FenceRestored || s.ownKeys != 0 {
		t.Fatalf("result = %+v, keys %d", res, s.ownKeys)
	}
}

// The caller's context ends while the server rotates (a timeout, a
// retiring manager's abort): the server goes on rotating, so no restore
// is sent (it would wait behind the rotation) and no KILL either (it
// cannot interrupt it). The fence is owed.
func TestRotateFollowerInnoDBMasterKey_AbortSendsNothing(t *testing.T) {
	s := newMKServer()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.onExec = func(_ context.Context, stmt string) {
		if stmt == followerKeyRotation.sql {
			cancel()
		}
	}
	res, err, discarded := runRotate(t, s, ctx, nil)
	if !errors.Is(err, ErrFenceNotRestored) || !res.RotationRunning || res.FenceRestored || res.Rotated || res.SessionID == 0 {
		t.Fatalf("result = %+v, %v; want an owed fence with the rotation running", res, err)
	}
	want := []string{mkDisableLogging, "SET GLOBAL super_read_only = OFF", followerKeyRotation.sql}
	if got := s.writes(); !slices.Equal(got, want) {
		t.Fatalf("statements = %q, want %q (no restore, no KILL)", got, want)
	}
	if !discarded() {
		t.Error("the session went back to the pool")
	}
}

// A rotation whose connection broke (an I/O deadline, a network fault)
// without the server answering may still run there: as for an abort,
// nothing is sent and the fence is owed. Only an error the server answered
// (a *MySQLError) shows the statement over.
func TestRotateFollowerInnoDBMasterKey_LostConnectionSendsNothing(t *testing.T) {
	s := newMKServer()
	s.fail = func(stmt string) error {
		if stmt == followerKeyRotation.sql {
			return driver.ErrBadConn
		}
		return nil
	}
	res, err, _ := runRotate(t, s, context.Background(), nil)
	if !errors.Is(err, ErrFenceNotRestored) || !res.RotationRunning || res.FenceRestored {
		t.Fatalf("result = %+v, %v; want the fence owed with the rotation possibly running", res, err)
	}
	if n := mkCount(s.writes(), "SET GLOBAL super_read_only = ON"); n != 0 {
		t.Fatalf("restore attempts = %d after a lost connection, want 0", n)
	}
}

// A rotation that returns success without a new key of the server's
// identity is not a rotation.
func TestRotateFollowerInnoDBMasterKey_NoNewKeyAfterSuccess(t *testing.T) {
	s := newMKServer()
	s.ownKeys, s.rotationAddsNoKey = 1, true
	res, err, _ := runRotate(t, s, context.Background(), []string{mkKey(mkUUID, 1)})
	if err == nil || !strings.Contains(err.Error(), "no new key") || res.Rotated || !res.FenceRestored {
		t.Fatalf("result = %+v, %v", res, err)
	}
}

// The fence restore after the rotation fails on both connections: the
// rotation is done and proven, and the fence is owed.
func TestRotateFollowerInnoDBMasterKey_FenceNotRestored(t *testing.T) {
	s := newMKServer()
	s.fail = func(stmt string) error {
		if stmt == "SET GLOBAL super_read_only = ON" {
			return errors.New("Lost connection")
		}
		return nil
	}
	res, err, _ := runRotate(t, s, context.Background(), nil)
	if !errors.Is(err, ErrFenceNotRestored) || !res.Rotated || res.FenceRestored || res.RotationRunning {
		t.Fatalf("result = %+v, %v", res, err)
	}
}

// keyRotationStatementPattern is ICU's (REGEXP_LIKE, case-insensitive) on
// the server; RE2 reads it the same way. TestInnoDBMasterKeyNative (r4)
// checks it against a real PROCESSLIST.
func TestKeyRotationStatementPattern(t *testing.T) {
	re := regexp.MustCompile("(?i)" + keyRotationStatementPattern)
	for _, tc := range []struct {
		info  string
		match bool
	}{
		{"ALTER INSTANCE ROTATE INNODB MASTER KEY", true},
		{"alter instance rotate innodb master key", true},
		{followerKeyRotation.sql, true},
		{"  /* bloodraven:follower-fence-lift */ ALTER INSTANCE\n ROTATE INNODB MASTER KEY", true},
		{"/* a */ /* b */ALTER INSTANCE ROTATE INNODB MASTER KEY", true},
		{"ALTER INSTANCE ROTATE BINLOG MASTER KEY", false},
		{"ALTER INSTANCE ROTATE INNODB MASTER KEYS", false},
		{"SELECT 'ALTER INSTANCE ROTATE INNODB MASTER KEY'", false},
		{"SELECT ID FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() AND REGEXP_LIKE(INFO, ?, 'i')", false},
		{"SET GLOBAL super_read_only = ON", false},
	} {
		if got := re.MatchString(tc.info); got != tc.match {
			t.Errorf("pattern on %q = %v, want %v", tc.info, got, tc.match)
		}
	}
}

func TestFenceReadOnlyFollower(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ro, sro    bool
		rotating   []uint64
		wantRaised bool
		wantFenced bool
		wantWrites []string
	}{
		{"fence down is raised", true, false, nil, true, true, []string{"SET SESSION lock_wait_timeout = 2", "SET GLOBAL super_read_only = ON"}},
		{"fenced: nothing to do", true, true, nil, false, true, nil},
		// A writable server is never touched.
		{"writable server", false, false, nil, false, false, nil},
		{"rotation running", true, false, []uint64{7}, false, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.readOnly, s.superReadOnly, s.rotating = tc.ro, tc.sro, tc.rotating
			_, conn := s.conn(t)
			res, err := fenceReadOnlyFollower(context.Background(), conn)
			if err != nil {
				t.Fatal(err)
			}
			if res.Raised != tc.wantRaised || res.Fenced() != tc.wantFenced || res.RotationRunning != (len(tc.rotating) > 0) ||
				res.ServerUUID != mkUUID || res.ReadOnly != tc.ro || res.SuperReadOnly != tc.sro {
				t.Fatalf("result = %+v", res)
			}
			if got := s.writes(); !slices.Equal(got, tc.wantWrites) {
				t.Fatalf("statements = %q, want %q", got, tc.wantWrites)
			}
		})
	}
	t.Run("raise not confirmed", func(t *testing.T) {
		s := newMKServer()
		s.superReadOnly = false
		s.fail = func(stmt string) error {
			if stmt == "SET GLOBAL super_read_only = ON" {
				return errors.New("Lock wait timeout exceeded")
			}
			return nil
		}
		_, conn := s.conn(t)
		res, err := fenceReadOnlyFollower(context.Background(), conn)
		if err == nil || res.Raised || res.Fenced() {
			t.Fatalf("result = %+v, %v", res, err)
		}
	})
}

func TestCheckReadOnlyFlags(t *testing.T) {
	s := newMKServer()
	s.superReadOnly = false
	db, _ := s.conn(t)
	ro, sro, err := checkReadOnlyFlags(context.Background(), db)
	if err != nil || !ro || sro {
		t.Fatalf("checkReadOnlyFlags = %v, %v, %v", ro, sro, err)
	}
}

// A pod replacement of a replica whose rotation's fence is owed asks the
// server whether a rotation runs or can still start from the session that
// sent the operator's. Nothing is written.
func TestKeyRotationQuiescence(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rotating   []uint64
		alive      map[uint64]bool
		serverUUID string
		sessionID  uint64
		wantListed bool
		wantQuiet  bool
	}{
		{"nothing runs, session gone", nil, nil, mkUUID, 7, false, true},
		{"a rotation runs", []uint64{9}, nil, mkUUID, 7, false, false},
		// The operator's session is still there: its statement may not
		// have started yet.
		{"session still listed", nil, map[uint64]bool{7: true}, mkUUID, 7, true, false},
		// Another server_uuid: the server restarted, which ended it.
		{"server restarted", nil, map[uint64]bool{7: true}, mkOtherUUID, 7, false, true},
		{"session unknown", nil, map[uint64]bool{7: true}, mkUUID, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.rotating = tc.rotating
			s.alive = tc.alive
			db, _ := s.conn(t)
			got, err := keyRotationQuiescence(context.Background(), db, tc.serverUUID, tc.sessionID)
			if err != nil {
				t.Fatal(err)
			}
			if got.ServerUUID != mkUUID || got.SessionListed != tc.wantListed || got.Quiet() != tc.wantQuiet ||
				!slices.Equal(got.RunningSessions, tc.rotating) {
				t.Fatalf("quiescence = %+v (quiet %v)", got, got.Quiet())
			}
			if w := s.writes(); len(w) != 0 {
				t.Fatalf("statements written = %q, want none", w)
			}
		})
	}
}
