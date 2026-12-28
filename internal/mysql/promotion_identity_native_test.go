package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// TestPromotionSessionIdentityNative is opt-in (BLOODRAVEN_MYSQL_NATIVE_TEST=1,
// docker). It runs the promotion's session identity reads and the KILL a
// successor sends (promotion_identity.go, on the production checker's
// pinned session) against a real server of the default MySQL image. The
// emergency promotion records which session of which server incarnation
// sent its clears (the attempt marker); a successor that finds that
// session still listed kills it before it acts, and one that finds the
// server restarted knows the session is gone. The unit tests model the
// server; what the operator rests on is what a real one does:
//
//   - CONNECTION_ID(), read in the same statement as the GTID snapshot, is
//     the session's information_schema.PROCESSLIST ID, so another session
//     can find it (ConnectionListed) and end it (KillConnection);
//   - UNIX_TIMESTAMP() - Uptime from performance_schema.global_status is
//     the server's start, stable for the life of the process (SameBoot
//     across reads) and moved by a restart, while server_uuid stays: a
//     restarted server is told from the same one, whatever the session ids
//     it hands out again;
//   - KILL of an id the server does not know answers ER_NO_SUCH_THREAD
//     (1094), which KillConnection counts as ended;
//   - the safety property: a statement already sent on a session but not
//     yet run (here SET GLOBAL super_read_only = OFF queued behind a user
//     lock wait in one multi-statement packet, the way a clear can sit in a
//     socket or behind a lock) is never applied once KILL ended the session
//     and it left the process list. The control case sends the same packet
//     without the KILL and shows the SET does apply when the lock is
//     released, so the KILL is what prevents it;
//   - a guarded clear evaluated inside its window installs its value past
//     the deadline when the statement stalls after the evaluation (SET
//     GLOBAL evaluates every assignment, then installs them),
//     and EndPromotionSessions, which finds the promotion's sessions by
//     program_name (PinPromotionSession tags them) and returns once they
//     left the process list, keeps it from ever installing.
func TestPromotionSessionIdentityNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native promotion session identity test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = "mysql:9.7"
	}
	name := fmt.Sprintf("bloodraven-promo-identity-native-%d", time.Now().UnixNano())
	out, err := exec.Command(docker, "run", "-d", "--name", name, "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD="+drainNativePassword, "-e", "MYSQL_ROOT_HOST=%", image).CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(docker, "logs", "--tail", "40", name).CombinedOutput(); err == nil {
				t.Logf("%s log:\n%s", name, logs)
			}
		}
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
	})
	ctx := context.Background()
	dsn := drainNativeWaitUp(t, docker, name)
	admin := drainNativeOpen(t, dsn, "")

	checker, err := mysql.NewChecker(dsn)
	if err != nil {
		t.Fatalf("checker: %v", err)
	}
	defer checker.Close()

	// (i) The snapshot's session id is the pinned session's, and its boot
	// time, server_uuid, gtid set and hostname are the server's.
	sess, err := checker.PinSession(ctx)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	snapReader, ok := sess.(mysql.PromotionSnapshotReader)
	if !ok {
		t.Fatal("the production checker's pinned session does not implement PromotionSnapshotReader")
	}
	snap, err := snapReader.ReadPromotionSnapshot(ctx)
	if err != nil {
		t.Fatalf("read promotion snapshot: %v", err)
	}
	t.Logf("promotion snapshot: %+v", snap)
	var uuid, gtids, host string
	var boot int64
	if err := admin.QueryRowContext(ctx, "SELECT @@server_uuid, @@global.gtid_executed, @@hostname").Scan(&uuid, &gtids, &host); err != nil {
		t.Fatal(err)
	}
	boot = promoNativeBootTime(t, admin)
	if snap.ServerUUID != uuid || snap.GtidExecuted != strings.TrimSpace(gtids) || snap.Hostname != host {
		t.Fatalf("snapshot %+v; the server has server_uuid %q, gtid_executed %q, hostname %q", snap, uuid, gtids, host)
	}
	if snap.ConnectionID == 0 {
		t.Fatal("the snapshot has no session id")
	}
	if snap.BootTime == 0 || !mysql.SameBoot(snap.BootTime, boot) {
		t.Fatalf("snapshot boot time %d; the server started at %d", snap.BootTime, boot)
	}
	// The id is the checker's own connection: listed, and tagged with the
	// operator's program_name.
	var listedUser, program string
	if err := admin.QueryRowContext(ctx, "SELECT USER FROM information_schema.PROCESSLIST WHERE ID = ?", snap.ConnectionID).Scan(&listedUser); err != nil {
		t.Fatalf("session %d is not in the process list: %v", snap.ConnectionID, err)
	}
	if err := admin.QueryRowContext(ctx, "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = ? AND ATTR_NAME = 'program_name'", snap.ConnectionID).Scan(&program); err != nil || program != mysql.ProgramNameOperator {
		t.Fatalf("session %d has program_name %q (%v), want the operator's %q", snap.ConnectionID, program, err, mysql.ProgramNameOperator)
	}
	idReader, ok := sess.(mysql.SessionIdentityReader)
	if !ok {
		t.Fatal("the production checker's pinned session does not implement SessionIdentityReader")
	}
	ident, err := idReader.ReadSessionIdentity(ctx)
	if err != nil {
		t.Fatalf("read session identity: %v", err)
	}
	if ident.ConnectionID != snap.ConnectionID || ident.ServerUUID != snap.ServerUUID || ident.Hostname != snap.Hostname || !mysql.SameBoot(ident.BootTime, snap.BootTime) {
		t.Fatalf("session identity %+v differs from the snapshot %+v on the same session", ident, snap)
	}

	// Another pinned session is another id, and lists this one.
	other, err := checker.PinSession(ctx)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	defer other.Close()
	otherIdent, err := other.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if otherIdent.ConnectionID == snap.ConnectionID {
		t.Fatalf("two pinned sessions report the same id %d", snap.ConnectionID)
	}
	lister, ok := other.(mysql.ConnectionLister)
	if !ok {
		t.Fatal("the production checker's pinned session does not implement ConnectionLister")
	}
	killer, ok := other.(mysql.ConnectionKiller)
	if !ok {
		t.Fatal("the production checker's pinned session does not implement ConnectionKiller")
	}
	if listed, err := lister.ConnectionListed(ctx, snap.ConnectionID); err != nil || !listed {
		t.Fatalf("ConnectionListed(%d) = %v, %v; want listed", snap.ConnectionID, listed, err)
	}

	// A discarded session is ended by the server: its id leaves the list,
	// and a KILL of it then answers ER_NO_SUCH_THREAD, which counts as
	// ended.
	sess.(mysql.SessionDiscarder).DiscardOnClose()
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	promoNativeWaitUnlisted(t, lister, snap.ConnectionID)
	if err := killer.KillConnection(ctx, snap.ConnectionID); err != nil {
		t.Fatalf("KillConnection of the ended session %d: %v; want nil (ER_NO_SUCH_THREAD)", snap.ConnectionID, err)
	}
	var raw *mysqldriver.MySQLError
	if _, err := admin.ExecContext(ctx, fmt.Sprintf("KILL %d", snap.ConnectionID)); err == nil || !errors.As(err, &raw) || raw.Number != 1094 {
		t.Fatalf("raw KILL of an ended session = %v; want MySQL error 1094", err)
	}

	// (iii) A queued SET GLOBAL super_read_only = OFF is ended by KILL
	// without being applied.
	promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")
	victimDB := promoNativeMultiStatementDB(t, dsn)
	holder, _ := drainNativeConn(t, admin)

	t.Run("kill ends the queued clear", func(t *testing.T) {
		promoNativeLock(t, holder)
		victim, victimID := drainNativeConn(t, victimDB)
		done := promoNativeQueueClear(victim)
		promoNativeWaitLockWait(t, admin, victimID)
		if listed, err := lister.ConnectionListed(ctx, uint64(victimID)); err != nil || !listed {
			t.Fatalf("ConnectionListed(%d) while it waits = %v, %v; want listed", victimID, listed, err)
		}
		if err := killer.KillConnection(ctx, uint64(victimID)); err != nil {
			t.Fatalf("KillConnection(%d): %v", victimID, err)
		}
		promoNativeWaitUnlisted(t, lister, uint64(victimID))
		promoNativeUnlock(t, holder)
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("the killed session's multi-statement returned no error")
			}
			t.Logf("killed session's statement: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("the killed session's statement did not return")
		}
		time.Sleep(time.Second)
		if !promoNativeSuperReadOnly(t, admin) {
			t.Fatal("super_read_only is OFF: the killed session's queued SET was applied")
		}
	})

	t.Run("control: without the kill the queued clear applies", func(t *testing.T) {
		promoNativeLock(t, holder)
		victim, victimID := drainNativeConn(t, victimDB)
		done := promoNativeQueueClear(victim)
		promoNativeWaitLockWait(t, admin, victimID)
		if !promoNativeSuperReadOnly(t, admin) {
			t.Fatal("super_read_only is OFF while the clear still waits on the lock")
		}
		promoNativeUnlock(t, holder)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("the queued clear: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("the queued clear did not return after the lock was released")
		}
		if promoNativeSuperReadOnly(t, admin) {
			t.Fatal("super_read_only is still ON: the queued SET did not apply, so the kill case proves nothing")
		}
		// The victim's GET_LOCK took the lock: release it for the cases
		// below.
		if _, err := victim.ExecContext(context.Background(), "DO RELEASE_LOCK('"+promoNativeLockName+"')"); err != nil {
			t.Fatalf("release the victim's lock: %v", err)
		}
		promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")
	})
	if t.Failed() {
		return
	}

	// (iv) The promotion's clears are bounded by the server's own clock:
	// the snapshot's ServerTimeMicros is the server's clock, a guarded
	// clear before its deadline applies, one past it leaves the flag as
	// it is, and a guarded clear that reaches the server late (queued
	// behind a lock wait in one packet, as a held socket would deliver
	// it) computes its value when it starts to run, so it does not apply
	// past its deadline. The control case shows the same queued statement
	// with a deadline it meets does apply.
	t.Run("guarded clears", func(t *testing.T) {
		if snap.ServerTimeMicros == 0 {
			t.Fatal("the snapshot has no server time")
		}
		if d := time.Since(time.UnixMicro(snap.ServerTimeMicros)); d < -5*time.Second || d > 5*time.Minute {
			t.Fatalf("snapshot server time %s is %s from the test's clock", time.UnixMicro(snap.ServerTimeMicros).UTC(), d)
		}
		g, err := checker.PinSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		clr, ok := g.(mysql.GuardedClearer)
		if !ok {
			t.Fatal("the production checker's pinned session does not implement GuardedClearer")
		}
		now := promoNativeServerMicros(t, admin)
		promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")
		if err := clr.ClearSuperReadOnlyBefore(ctx, now-1_000_000); err != nil {
			t.Fatalf("clear past its deadline: %v", err)
		}
		if !promoNativeSuperReadOnly(t, admin) {
			t.Fatal("a super_read_only clear past its deadline applied")
		}
		if err := clr.ClearReadOnlyBefore(ctx, now-1_000_000); err != nil {
			t.Fatalf("read_only clear past its deadline: %v", err)
		}
		if !promoNativeFlag(t, admin, "read_only") {
			t.Fatal("a read_only clear past its deadline applied")
		}
		now = promoNativeServerMicros(t, admin)
		if err := clr.ClearSuperReadOnlyBefore(ctx, now+30_000_000); err != nil {
			t.Fatalf("clear before its deadline: %v", err)
		}
		if promoNativeSuperReadOnly(t, admin) || !promoNativeFlag(t, admin, "read_only") {
			t.Fatal("a super_read_only clear before its deadline did not apply (or moved read_only)")
		}
		if err := clr.ClearReadOnlyBefore(ctx, now+30_000_000); err != nil {
			t.Fatalf("read_only clear before its deadline: %v", err)
		}
		if promoNativeFlag(t, admin, "read_only") {
			t.Fatal("a read_only clear before its deadline did not apply")
		}
		promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")

		queue := func(conn *sql.Conn, deadline int64) <-chan error {
			done := make(chan error, 1)
			go func() {
				cctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cctx, "DO GET_LOCK('"+promoNativeLockName+"', 60); "+
					fmt.Sprintf("SET GLOBAL super_read_only = IF(CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6)) < %d, 0, @@global.super_read_only)", deadline))
				done <- err
			}()
			return done
		}
		for _, c := range []struct {
			name      string
			budget    int64
			wantApply bool
		}{
			{name: "late clear past its deadline", budget: 1_000_000},
			{name: "control: queued clear within its deadline", budget: 60_000_000, wantApply: true},
		} {
			promoNativeLock(t, holder)
			victim, victimID := drainNativeConn(t, victimDB)
			done := queue(victim, promoNativeServerMicros(t, admin)+c.budget)
			promoNativeWaitLockWait(t, admin, victimID)
			time.Sleep(2 * time.Second)
			promoNativeUnlock(t, holder)
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("%s: the queued clear did not return", c.name)
			}
			if applied := !promoNativeSuperReadOnly(t, admin); applied != c.wantApply {
				t.Fatalf("%s: applied = %v, want %v", c.name, applied, c.wantApply)
			}
			// The queued GET_LOCK took the lock once the holder released
			// it: release it, or the next case's holder waits for it.
			if _, err := victim.ExecContext(context.Background(), "DO RELEASE_LOCK('"+promoNativeLockName+"')"); err != nil {
				t.Fatalf("%s: release the victim's lock: %v", c.name, err)
			}
			promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")
		}
	})
	if t.Failed() {
		return
	}

	// (v) A guarded clear's deadline bounds the moment the server evaluates
	// its value, not the moment it installs it: SET GLOBAL evaluates every
	// assignment of the statement, then installs them. Here the clear is
	// evaluated inside its window and the statement then stalls in a later
	// assignment's user lock wait, past the deadline. Released, it installs
	// the 0 it evaluated (the control); ended by mysql.EndPromotionSessions
	// while it waits, which finds it by the promotion's program_name and
	// returns only once it left the process list, it never does. And
	// PinPromotionSession's session carries that program_name, so the
	// sidecar can find the operator's promotion.
	t.Run("evaluated clear and the promotion sessions", func(t *testing.T) {
		pinner, ok := checker.(mysql.PromotionSessionPinner)
		if !ok {
			t.Fatal("the production checker does not implement PromotionSessionPinner")
		}
		ps, err := pinner.PinPromotionSession(ctx)
		if err != nil {
			t.Fatalf("pin the promotion session: %v", err)
		}
		pid, err := ps.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var program string
		if err := admin.QueryRowContext(ctx, "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = ? AND ATTR_NAME = 'program_name'", pid.ConnectionID).Scan(&program); err != nil || program != mysql.ProgramNamePromotion {
			t.Fatalf("the promotion session %d has program_name %q (%v), want %q", pid.ConnectionID, program, err, mysql.ProgramNamePromotion)
		}
		if _, ok := ps.(mysql.GuardedClearer); !ok {
			t.Fatal("the promotion session does not implement GuardedClearer")
		}
		// The operator's own check (VerifyPromotionTag) reads it
		// discoverable, on this server that keeps the attributes.
		promoNativeCheckDiscoverability(t, dsn, true, "")
		promoNativeWaitOnlyPromotionSession(t, admin, pid.ConnectionID)
		// An idle promotion session is ended too, and only it: the
		// checker's own sessions (program_name bloodraven-operator) stay.
		ended, err := mysql.EndPromotionSessions(ctx, admin)
		if err != nil || ended.AttributesUnavailable || len(ended.IDs) != 1 || ended.IDs[0] != pid.ConnectionID {
			t.Fatalf("EndPromotionSessions = %+v, %v; want the idle promotion session %d alone", ended, err, pid.ConnectionID)
		}
		if listed, err := lister.ConnectionListed(ctx, otherIdent.ConnectionID); err != nil || !listed {
			t.Fatalf("the operator's own session %d was ended too (%v, %v)", otherIdent.ConnectionID, listed, err)
		}
		_ = ps.Close()

		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnectionAttributes = mysql.WithProgramName(cfg.ConnectionAttributes, mysql.ProgramNamePromotion)
		connector, err := mysqldriver.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		promoDB := sql.OpenDB(connector)
		defer promoDB.Close()
		stall := func(conn *sql.Conn, deadline int64) <-chan error {
			done := make(chan error, 1)
			go func() {
				cctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cctx, fmt.Sprintf("SET GLOBAL super_read_only = IF(CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6)) < %d, 0, @@global.super_read_only), "+
					"@br_hold = GET_LOCK('%s', 60)", deadline, promoNativeLockName))
				done <- err
			}()
			return done
		}
		for _, c := range []struct {
			name      string
			end       bool
			wantApply bool
		}{
			{name: "control: evaluated in time, installed past the deadline", wantApply: true},
			{name: "ended while it stalls: never installed", end: true},
		} {
			promoNativeLock(t, holder)
			victim, victimID := drainNativeConn(t, promoDB)
			done := stall(victim, promoNativeServerMicros(t, admin)+1_000_000)
			promoNativeWaitLockWait(t, admin, victimID)
			// Past the clear's deadline while it still stalls.
			time.Sleep(2 * time.Second)
			if !promoNativeSuperReadOnly(t, admin) {
				t.Fatalf("%s: super_read_only is OFF while the statement still stalls", c.name)
			}
			if c.end {
				ended, err := mysql.EndPromotionSessions(ctx, admin)
				if err != nil || ended.AttributesUnavailable || !slices.Contains(ended.IDs, uint64(victimID)) {
					t.Fatalf("%s: EndPromotionSessions = %+v, %v; want session %d ended", c.name, ended, err, victimID)
				}
				if listed, err := lister.ConnectionListed(ctx, uint64(victimID)); err != nil || listed {
					t.Fatalf("%s: session %d listed after EndPromotionSessions returned (%v, %v)", c.name, victimID, listed, err)
				}
			}
			promoNativeUnlock(t, holder)
			select {
			case err := <-done:
				if c.end && err == nil {
					t.Fatalf("%s: the ended session's statement returned no error", c.name)
				}
				if !c.end && err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("%s: the stalled statement did not return", c.name)
			}
			time.Sleep(time.Second)
			if applied := !promoNativeSuperReadOnly(t, admin); applied != c.wantApply {
				t.Fatalf("%s: applied = %v, want %v", c.name, applied, c.wantApply)
			}
			if !c.end {
				if _, err := victim.ExecContext(context.Background(), "DO RELEASE_LOCK('"+promoNativeLockName+"')"); err != nil {
					t.Fatalf("%s: release the victim's lock: %v", c.name, err)
				}
			}
			promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")
		}
	})
	if t.Failed() {
		return
	}

	// (ii) A restart moves the boot time; server_uuid stays.
	before, err := other.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(docker, "restart", name).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v\n%s", err, out)
	}
	if _, err := other.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx); err == nil {
		t.Fatal("a session pinned before the restart still reads")
	}
	// The host port can change across a restart.
	dsn = drainNativeWaitUp(t, docker, name)
	checker2, err := mysql.NewChecker(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer checker2.Close()
	sess2, err := checker2.PinSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	after, err := sess2.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("identity before the restart %+v, after %+v", before, after)
	if after.ServerUUID != before.ServerUUID || after.Hostname != before.Hostname {
		t.Fatalf("after the restart server_uuid/hostname %q/%q; want %q/%q", after.ServerUUID, after.Hostname, before.ServerUUID, before.Hostname)
	}
	if after.BootTime == 0 || mysql.SameBoot(before.BootTime, after.BootTime) {
		t.Fatalf("boot time %d before the restart, %d after; want it moved", before.BootTime, after.BootTime)
	}
	admin2 := drainNativeOpen(t, dsn, "")
	if b := promoNativeBootTime(t, admin2); !mysql.SameBoot(after.BootTime, b) {
		t.Fatalf("boot time after the restart %d; the server reports %d", after.BootTime, b)
	}

	// (vi) A server that keeps no connection attributes: a group may set
	// performance_schema_session_connect_attrs_size=0, which leaves every
	// session without its program_name, or run with performance_schema off.
	// EndPromotionSessions still finds the stalled clear, by its statement
	// text in information_schema.PROCESSLIST, and keeps it from installing;
	// and it ends no other session (a lookup by program_name alone answered
	// "no promotion session" on the first server, and the sidecar reported
	// promoEnded over a pending clear; on the second it ended every
	// session, the operator's planned-failover session included).
	for _, c := range []struct {
		name  string
		args  []string
		noPFS bool
	}{
		{name: "connection attributes not kept", args: []string{"--performance-schema-session-connect-attrs-size=0"}},
		{name: "performance_schema off", args: []string{"--performance-schema=OFF"}, noPFS: true},
	} {
		t.Run("evaluated clear without attributes: "+c.name, func(t *testing.T) {
			promoNativeNoAttributes(t, docker, image, c.args, c.noPFS)
		})
	}

	// (vii) A server that keeps the operator's pool attributes but not the
	// promotion's, which differ only by the longer program_name: the server
	// truncates a session's attributes from the end, so the promotion
	// session lists no tag while the pool's does. Both the promotion's own
	// check and the poll's probe, which measures the promotion's attributes
	// from the pool's, read it undiscoverable.
	t.Run("promotion attributes larger than the server keeps", func(t *testing.T) {
		// checker2: the default server's port may have moved at its restart.
		probe, err := checker2.(mysql.PromotionDiscoverabilityProber).ProbePromotionDiscoverability(ctx)
		if err != nil || !probe.Discoverable || probe.ConnectAttrsNeeded == 0 {
			t.Fatalf("probe of the default server = %+v, %v", probe, err)
		}
		size := probe.ConnectAttrsNeeded - 1
		dsn := promoNativeStart(t, docker, image, fmt.Sprintf("--performance-schema-session-connect-attrs-size=%d", size))
		promoNativeCheckDiscoverability(t, dsn, false, mysql.PromotionUndiscoverableConnectAttrsSize)
		// The pool's tag is kept: the boundary is the promotion's longer
		// name, not a server that keeps nothing.
		tight, err := mysql.NewChecker(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer tight.Close()
		pool, err := tight.PinSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		got, err := pool.(mysql.PromotionTagVerifier).VerifyPromotionTag(ctx)
		if err != nil || got.Reason != mysql.PromotionUndiscoverableTagMismatch || got.ProgramName != mysql.ProgramNameOperator {
			t.Fatalf("a pool session on a server keeping %d bytes = %+v, %v; want its operator tag kept", size, got, err)
		}
	})
}

// promoNativeStart starts a server with args, removed at the end of t, and
// returns its DSN.
func promoNativeStart(t *testing.T, docker, image string, args ...string) string {
	t.Helper()
	name := fmt.Sprintf("bloodraven-promo-attrs-native-%d", time.Now().UnixNano())
	run := append([]string{"run", "-d", "--name", name, "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD=" + drainNativePassword, "-e", "MYSQL_ROOT_HOST=%", image}, args...)
	if out, err := exec.Command(docker, run...).CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(docker, "logs", "--tail", "40", name).CombinedOutput(); err == nil {
				t.Logf("%s log:\n%s", name, logs)
			}
		}
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
	})
	return drainNativeWaitUp(t, docker, name)
}

// promoNativeNoAttributes runs subtest (vi) on a server started with args.
func promoNativeNoAttributes(t *testing.T, docker, image string, args []string, noPFS bool) {
	ctx := context.Background()
	name := fmt.Sprintf("bloodraven-promo-noattrs-native-%d", time.Now().UnixNano())
	run := append([]string{"run", "-d", "--name", name, "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD=" + drainNativePassword, "-e", "MYSQL_ROOT_HOST=%", image}, args...)
	if out, err := exec.Command(docker, run...).CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(docker, "logs", "--tail", "40", name).CombinedOutput(); err == nil {
				t.Logf("%s log:\n%s", name, logs)
			}
		}
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
	})
	dsn := drainNativeWaitUp(t, docker, name)
	admin := drainNativeOpen(t, dsn, "")
	promoNativeExec(t, admin, "SET GLOBAL super_read_only = ON")

	// The promotion's and the operator's sessions, as the production
	// checker tags them; the server keeps neither tag.
	promoDB := drainNativeOpen(t, dsn, mysql.ProgramNamePromotion)
	operatorDB := drainNativeOpen(t, dsn, mysql.ProgramNameOperator)
	_, operatorID := drainNativeConn(t, operatorDB)
	holder, _ := drainNativeConn(t, admin)
	victim, victimID := drainNativeConn(t, promoDB)
	// Neither server errs on the attributes: with performance_schema off
	// its tables are there and answer empty, so only the settings tell
	// that the attributes are not kept (AttributesUnavailable).
	var tagged int
	if err := admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.session_connect_attrs WHERE ATTR_NAME = 'program_name' AND ATTR_VALUE = ?", mysql.ProgramNamePromotion).Scan(&tagged); err != nil || tagged != 0 {
		t.Fatalf("the server kept %d promotion tags (%v); the case needs none and no error", tagged, err)
	}
	var pfs, size int64
	if err := admin.QueryRowContext(ctx, "SELECT @@global.performance_schema, @@global.performance_schema_session_connect_attrs_size").Scan(&pfs, &size); err != nil {
		t.Fatalf("read the attribute settings: %v", err)
	}
	if noPFS != (pfs == 0) || (!noPFS && size != 0) {
		t.Fatalf("performance_schema=%d, performance_schema_session_connect_attrs_size=%d: not the case's server", pfs, size)
	}

	// The operator's own check (VerifyPromotionTag): on this server its
	// promotion session reads undiscoverable, before it would change
	// anything, and the poll's probe says so ahead of time.
	wantReason := mysql.PromotionUndiscoverableConnectAttrsSize
	if noPFS {
		wantReason = mysql.PromotionUndiscoverablePerformanceSchemaOff
	}
	promoNativeCheckDiscoverability(t, dsn, false, wantReason)

	promoNativeLock(t, holder)
	done := make(chan error, 1)
	go func() {
		cctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		_, err := victim.ExecContext(cctx, fmt.Sprintf("SET GLOBAL super_read_only = IF(CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6)) < %d, 0, @@global.super_read_only), "+
			"@br_hold = GET_LOCK('%s', 60)", promoNativeServerMicros(t, admin)+1_000_000, promoNativeLockName))
		done <- err
	}()
	promoNativeWaitLockWait(t, admin, victimID)
	// Past the clear's deadline while it still stalls.
	time.Sleep(2 * time.Second)
	if !promoNativeSuperReadOnly(t, admin) {
		t.Fatal("super_read_only is OFF while the statement still stalls")
	}
	ended, err := mysql.EndPromotionSessions(ctx, admin)
	if err != nil || !ended.AttributesUnavailable || !slices.Equal(ended.IDs, []uint64{uint64(victimID)}) {
		t.Fatalf("EndPromotionSessions = %+v, %v; want session %d alone, attributes unavailable", ended, err, victimID)
	}
	var n int
	if err := admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", operatorID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("the operator's session %d was ended too (%d, %v)", operatorID, n, err)
	}
	promoNativeUnlock(t, holder)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the ended session's statement returned no error")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the stalled statement did not return")
	}
	time.Sleep(time.Second)
	if !promoNativeSuperReadOnly(t, admin) {
		t.Fatal("the ended clear installed super_read_only=OFF")
	}
}

// promoNativeWaitOnlyPromotionSession waits until id is the only promotion
// session the server lists. It drops a session some time after the client
// closed it, so one that promoNativeCheckDiscoverability used may remain.
func promoNativeWaitOnlyPromotionSession(t *testing.T, admin *sql.DB, id uint64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var others int
		if err := admin.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM performance_schema.session_connect_attrs "+
			"WHERE ATTR_NAME = 'program_name' AND ATTR_VALUE = ? AND PROCESSLIST_ID <> ?", mysql.ProgramNamePromotion, id).Scan(&others); err != nil {
			t.Fatalf("list the promotion sessions: %v", err)
		}
		if others == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d closed promotion sessions are still listed after 30s", others)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// promoNativeCheckDiscoverability checks the operator's checks of its
// promotion session on the server at dsn: the session PinPromotionSession
// pins reads its own tag (PromotionTagVerifier) as discoverable, or not for
// wantReason; a session pinned from the pool, which carries the operator's
// tag, never is; and the poll's probe (PromotionDiscoverabilityProber)
// gives the same answer through the pool.
func promoNativeCheckDiscoverability(t *testing.T, dsn string, want bool, wantReason mysql.PromotionUndiscoverableReason) {
	t.Helper()
	ctx := context.Background()
	checker, err := mysql.NewChecker(dsn)
	if err != nil {
		t.Fatalf("checker: %v", err)
	}
	defer checker.Close()
	ps, err := checker.(mysql.PromotionSessionPinner).PinPromotionSession(ctx)
	if err != nil {
		t.Fatalf("pin the promotion session: %v", err)
	}
	defer ps.Close()
	got, err := ps.(mysql.PromotionTagVerifier).VerifyPromotionTag(ctx)
	if err != nil {
		t.Fatalf("VerifyPromotionTag on the promotion session: %v", err)
	}
	t.Logf("promotion session: %+v", got)
	if got.Discoverable != want || got.Reason != wantReason {
		t.Fatalf("VerifyPromotionTag on the promotion session = %+v; want discoverable=%v reason %q", got, want, wantReason)
	}
	if want && got.ProgramName != mysql.ProgramNamePromotion {
		t.Fatalf("the promotion session lists program_name %q", got.ProgramName)
	}
	pool, err := checker.PinSession(ctx)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	defer pool.Close()
	poolGot, err := pool.(mysql.PromotionTagVerifier).VerifyPromotionTag(ctx)
	if err != nil || poolGot.Discoverable {
		t.Fatalf("VerifyPromotionTag on a pool session = %+v, %v; want undiscoverable", poolGot, err)
	}
	if want && (poolGot.Reason != mysql.PromotionUndiscoverableTagMismatch || poolGot.ProgramName != mysql.ProgramNameOperator) {
		t.Fatalf("VerifyPromotionTag on a pool session = %+v; want tagMismatch naming %q", poolGot, mysql.ProgramNameOperator)
	}
	probed, err := checker.(mysql.PromotionDiscoverabilityProber).ProbePromotionDiscoverability(ctx)
	if err != nil {
		t.Fatalf("ProbePromotionDiscoverability: %v", err)
	}
	t.Logf("probe: %+v", probed)
	if probed.Discoverable != want || probed.Reason != wantReason {
		t.Fatalf("ProbePromotionDiscoverability = %+v; want discoverable=%v reason %q", probed, want, wantReason)
	}
	if want && (probed.ConnectAttrsNeeded == 0 || probed.ConnectAttrsSize > 0 && int64(probed.ConnectAttrsNeeded) > probed.ConnectAttrsSize) {
		t.Fatalf("ProbePromotionDiscoverability = %+v; want the promotion's attributes measured and fitting", probed)
	}
}

// promoNativeServerMicros reads the server's clock in Unix microseconds,
// as the promotion's snapshot does.
func promoNativeServerMicros(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var v int64
	if err := db.QueryRowContext(context.Background(), "SELECT CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6))").Scan(&v); err != nil {
		t.Fatalf("read the server's clock: %v", err)
	}
	return v
}

// promoNativeFlag reads @@global.<name>.
func promoNativeFlag(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var v int
	if err := db.QueryRowContext(context.Background(), "SELECT @@global."+name).Scan(&v); err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return v == 1
}

func promoNativeBootTime(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var boot int64
	if err := db.QueryRowContext(context.Background(), "SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) "+
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'").Scan(&boot); err != nil {
		t.Fatalf("read boot time: %v", err)
	}
	return boot
}

func promoNativeExec(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// promoNativeMultiStatementDB opens an untagged pool whose connections
// send several statements in one packet.
func promoNativeMultiStatementDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MultiStatements = true
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

const promoNativeLockName = "br_promo"

func promoNativeLock(t *testing.T, holder *sql.Conn) {
	t.Helper()
	var got sql.NullInt64
	if err := holder.QueryRowContext(context.Background(), "SELECT GET_LOCK(?, 60)", promoNativeLockName).Scan(&got); err != nil || got.Int64 != 1 {
		t.Fatalf("GET_LOCK = %v, %v; want 1", got, err)
	}
}

func promoNativeUnlock(t *testing.T, holder *sql.Conn) {
	t.Helper()
	var got sql.NullInt64
	if err := holder.QueryRowContext(context.Background(), "SELECT RELEASE_LOCK(?)", promoNativeLockName).Scan(&got); err != nil || got.Int64 != 1 {
		t.Fatalf("RELEASE_LOCK = %v, %v; want 1", got, err)
	}
}

// promoNativeQueueClear sends the lock wait and the clear in one packet on
// conn and returns the result when the server answers.
func promoNativeQueueClear(conn *sql.Conn) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		_, err := conn.ExecContext(ctx, "DO GET_LOCK('"+promoNativeLockName+"', 60); SET GLOBAL super_read_only = OFF")
		done <- err
	}()
	return done
}

// promoNativeWaitLockWait waits until session id waits on the user lock.
func promoNativeWaitLockWait(t *testing.T, admin *sql.DB, id int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var state sql.NullString
	for time.Now().Before(deadline) {
		err := admin.QueryRowContext(context.Background(), "SELECT STATE FROM information_schema.PROCESSLIST WHERE ID = ?", id).Scan(&state)
		if err == nil && strings.Contains(strings.ToLower(state.String), "lock") {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("session %d does not wait on the user lock (state %q)", id, state.String)
}

func promoNativeWaitUnlisted(t *testing.T, l mysql.ConnectionLister, id uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		listed, err := l.ConnectionListed(context.Background(), id)
		if err != nil {
			t.Fatalf("ConnectionListed(%d): %v", id, err)
		}
		if !listed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %d is still listed after 5s", id)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func promoNativeSuperReadOnly(t *testing.T, db *sql.DB) bool {
	t.Helper()
	var on int
	if err := db.QueryRowContext(context.Background(), "SELECT @@global.super_read_only").Scan(&on); err != nil {
		t.Fatal(err)
	}
	return on == 1
}
