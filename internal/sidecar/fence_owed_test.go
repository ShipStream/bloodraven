package sidecar

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// What a fence deferred behind a master key rotation leaves owed, and what
// the startup safety net's operator answer renews: the review findings on
// the sidecar's fence behind a rotation (wrap-up item 3).

// serverNetMysql is netMysql as the sidecar server's MySQL.
type serverNetMysql struct{ *netMysql }

func (serverNetMysql) queryStatus(context.Context) (*StatusInfo, error) { return &StatusInfo{}, nil }
func (serverNetMysql) isConnectable(context.Context) bool               { return true }

// A sidecar restarts on the confirmed primary while a long write holds the
// global read lock, so its startup fence gives up at the server's lock
// wait (1205, no rotation) and the startup grace is withheld. The
// operator's startup answer names this site, and this pod or no pod, and
// accepted the report: it renews the lease as the monitor's own answer
// would, from the request's send. No watchdog check before the monitor's
// first tick, nor any check through a full lease, fences or kills the
// primary. An answer that renews nothing leaves the lease due, and the
// watchdog fences at once.
func TestAcceptedStartupAnswerRenewsTheLeaseWithoutTheGrace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer *ActiveSiteAnswer
		renews bool
	}{
		{"this site and this pod, accepted", activePodIs("iad", testPod), true},
		{"this site, no pod, accepted", activeIs("iad"), true},
		{"this site, no pod, not accepted", &ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol}, false},
		{"operator unreachable", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &netMysql{setErr: errLockWait} // writable; the write waits 2s and gives up
			killer := &recordingKiller{n: 1}
			now := time.Date(2026, 12, 16, 3, 0, 0, 0, time.UTC)
			fm, clk := newStartupMonitor(db, now, tc.answer)
			fm.WithKiller(killer)
			srv := NewServer(serverNetMysql{db}, ":0", testLogger())
			srv.SetTopology(fm.topology)
			srv.SetFencing(fm)
			cfg := safetyNetConfig("127.0.0.1:1", "iad")
			if tc.answer != nil {
				cfg = startupConfig(newStartupOperator(t, *tc.answer), testPod)
			}

			handOffSafetyNet(srv, fm, srv.RunSafetyNet(context.Background(), cfg))
			if !srv.StartupGraceWithheld() {
				t.Fatal("the startup fence failed on a writable server, yet the grace was granted")
			}
			if db.sets != 1 {
				t.Fatalf("sets=%d after the startup safety net, want its one attempt", db.sets)
			}

			// The watchdog runs every second; the monitor's first tick
			// comes at the check interval (5s). Through a full lease and
			// beyond, with the long write still holding the lock.
			for sec := 1; sec <= 25; sec++ {
				clk.Advance(time.Second)
				fm.WatchdogCheck(context.Background())
				if !tc.renews && sec == 1 {
					if db.sets < 2 {
						t.Fatal("the lease was renewed by an answer that renews nothing: no fence one second after start")
					}
					return
				}
				if sec%5 == 0 {
					fm.Check(context.Background())
				}
				if db.sets != 1 || killer.calls != 0 {
					t.Fatalf("%ds after start: sets=%d kills=%d; the confirmed primary was fenced or killed", sec, db.sets, killer.calls)
				}
			}
			if fm.IsFenced() || db.superReadOnly || fm.SafetyNetPending() {
				t.Fatalf("fenced=%v superReadOnly=%v pending=%v after a full lease; want the confirmed primary writable and the net settled",
					fm.IsFenced(), db.superReadOnly, fm.SafetyNetPending())
			}
		})
	}
}

// newStartupMonitor is a monitor for this pod of iad that has not started:
// no startup grace seeded yet. answer is the operator's /active-site
// answer (nil: unreachable); the peer reaches the operator.
func newStartupMonitor(db *netMysql, now time.Time, answer *ActiveSiteAnswer) (*FencingMonitor, *clock.FakeClock) {
	clk := clock.NewFakeClock(now)
	active := func(r *http.Request) (*http.Response, error) {
		if answer == nil {
			return nil, errors.New("operator unreachable")
		}
		return jsonResponse(http.StatusOK, *answer)(r)
	}
	fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", active},
		{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
		{"/peer/active-site", jsonResponse(http.StatusNoContent, nil)},
	}).WithPod(testPod).WithSafetyNet(db)
	return fm, clk
}

// deferredRig is a fence rig whose server was read writable, with a fence
// reason that is no demotion (the operator names pdx active), and whose
// watchdog then found it read-only and rotating: the fence is owed.
func deferredRig(t *testing.T) (*fenceRig, *recordingKiller) {
	t.Helper()
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable, observed

	rig.db.readOnly = true
	rig.db.rotations = []uint64{42}
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.sets != 0 || killer.calls != 0 {
		t.Fatalf("sets=%d kills=%d: the watchdog wrote to, or killed, a read-only rotating server", rig.db.sets, killer.calls)
	}
	return rig, killer
}

// A required fence deferred behind a rotation stays owed: the watchdog
// alone (no monitor tick, no demotion) retries it every second and raises
// it once the rotation ends on a server that stays read-only.
func TestWatchdogRaisesAnOwedFenceAfterTheRotationEnds(t *testing.T) {
	rig, killer := deferredRig(t)
	for range 3 {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
	}
	if rig.db.sets != 0 {
		t.Fatalf("sets=%d while the rotation runs", rig.db.sets)
	}
	rig.db.rotations = nil
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly || !rig.fm.IsFenced() {
		t.Fatalf("superReadOnly=%v fenced=%v: the owed fence was not raised by the watchdog after the rotation", rig.db.superReadOnly, rig.fm.IsFenced())
	}
	if killer.calls != 0 {
		t.Errorf("mysqld killed %d times", killer.calls)
	}
	if rig.fm.RotationInFlight() {
		t.Error("RotationInFlight stayed true after the owed fence landed")
	}
}

// A server read-only when the fence deferred that turns writable while the
// rotation still runs is fenced by the watchdog on its next second, within
// the fence budget, not on the monitor's next tick: the write gives up
// behind the rotation and mysqld is killed.
func TestWatchdogFencesAnOwedFenceOnAServerTurnedWritable(t *testing.T) {
	rig, killer := deferredRig(t)
	rig.db.readOnly = false
	rig.db.setErr = errLockWait
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.sets != 1 {
		t.Fatalf("sets=%d: the watchdog did not write to the server that turned writable", rig.db.sets)
	}
	if killer.calls != 1 {
		t.Fatalf("killer called %d times, want 1: the write timed out behind the rotation on a writable server", killer.calls)
	}
}

// A retried owed fence that fails on a server still read read-only is not
// a kill: nothing arms one. It is logged once and retried.
func TestWatchdogDoesNotKillAReadOnlyServerWhoseOwedFenceFails(t *testing.T) {
	rig, killer := deferredRig(t)
	logs := rotationLogs(rig.fm)
	rig.db.rotations = nil
	rig.db.setErr = errors.New("Error 1227: Access denied; you need the SUPER privilege")
	for range 3 {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
	}
	if rig.db.sets != 3 {
		t.Fatalf("sets=%d over 3 seconds, want a retry each second", rig.db.sets)
	}
	if killer.calls != 0 {
		t.Fatalf("killer called %d times on a read-only server", killer.calls)
	}
	if got := logs.count("SELF-FENCING FAILED: could not set super_read_only"); got != 1 {
		t.Errorf("failed retry logged %d times, want once", got)
	}
	if got := logs.count("killing mysqld"); got != 0 {
		t.Errorf("a kill was logged %d times though none was armed", got)
	}
	rig.db.setErr = nil
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the owed fence was not raised once the write could land")
	}
}

// A deferral answered after a newer probe read MySQL writable (the
// watchdog's probe started before the monitor's) does not overwrite that
// read: the watchdog stays armed, and a required fence that then fails
// kills the writable mysqld.
func TestAnOlderDeferralDoesNotDisarmANewerWritableRead(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	deferredAt := rig.clk.Now()
	rig.clk.Advance(200 * time.Millisecond)
	rig.fm.observeMySQLAt(false, rig.clk.Now()) // the monitor's newer read
	rig.clk.Advance(200 * time.Millisecond)
	rig.fm.noteFenceDeferred(internalmysql.FenceOutcome{Kind: internalmysql.FenceDeferredRotation, Probed: true, ReadOnly: true, RotationSessions: []uint64{42}},
		deferredAt, false, fenceReasonMismatch)
	rig.fm.mu.Lock()
	writable := rig.fm.lastSeenWritable
	rig.fm.mu.Unlock()
	if !writable {
		t.Fatal("the older deferral overwrote the newer writable read")
	}
	rig.fm.kill(fenceReasonMismatch)
	if killer.calls != 1 {
		t.Fatalf("killer called %d times, want 1: the writable mysqld whose fence failed was spared", killer.calls)
	}
}

// A deferral reads super_read_only OFF: a fenced state established before
// (the operator then lowered the fence for a follower's rotation) is not
// kept or refreshed, and the report says readOnly. Neither is it kept when
// the monitor's own super_read_only read finds the fence down.
func TestADeferralDoesNotRefreshAnEarlierFencedProof(t *testing.T) {
	t.Run("deferred safety net", func(t *testing.T) {
		m := &netMysql{readOnly: true, superReadOnly: true}
		fm, clk := newSafetyNetMonitor(m, site("pdx"))
		fm.noteFenceState(FenceStateFenced, fm.proofStart())
		m.superReadOnly, m.rotations = false, []uint64{42}
		clk.Advance(time.Minute)
		fm.ArmSafetyNet()
		fm.Check(context.Background())
		if m.sets != 0 {
			t.Fatalf("sets=%d behind a rotation", m.sets)
		}
		if got := fm.Report().Fence.State; got != FenceStateReadOnly {
			t.Fatalf("report: fence state %q while the deferral read super_read_only OFF, want %q", got, FenceStateReadOnly)
		}
	})
	t.Run("monitor reads the fence down", func(t *testing.T) {
		rig := newFenceRig(t)
		rig.setOperator(activeIs("pdx"))
		rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
		rig.db.readOnly, rig.db.superReadOnly = true, true
		rig.tick()
		if got := rig.fm.Report().Fence.State; got != FenceStateFenced {
			t.Fatalf("report: fence state %q on a super-fenced standby, want %q", got, FenceStateFenced)
		}
		rig.db.superReadOnly = false
		rig.tick()
		if got := rig.fm.Report().Fence.State; got != FenceStateReadOnly {
			t.Fatalf("report: fence state %q after super_read_only read OFF, want %q", got, FenceStateReadOnly)
		}
	})
}

// rotation_in_flight ends with the fence it was owed for, however that
// settles: the operator restores the fence itself, the operator confirms
// the site active, or the fence reason ends.
func TestRotationInFlightEndsWhenNoFenceIsOwed(t *testing.T) {
	t.Run("operator restores the fence", func(t *testing.T) {
		m := &netMysql{readOnly: true, rotations: []uint64{42}}
		fm, clk := newSafetyNetMonitor(m, site("pdx"))
		fm.ArmSafetyNet()
		fm.Check(context.Background())
		if !fm.RotationInFlight() {
			t.Fatal("RotationInFlight false while the safety net defers")
		}
		m.rotations, m.superReadOnly = nil, true
		clk.Advance(5 * time.Second)
		fm.Check(context.Background())
		if fm.SafetyNetPending() || fm.RotationInFlight() {
			t.Fatalf("pending=%v rotationInFlight=%v after the operator restored the fence", fm.SafetyNetPending(), fm.RotationInFlight())
		}
	})
	t.Run("operator confirms the site active", func(t *testing.T) {
		m := &netMysql{readOnly: true, rotations: []uint64{42}}
		fm, _ := newSafetyNetMonitor(m, site("iad"))
		fm.ArmSafetyNetDeferred(internalmysql.FenceOutcome{Kind: internalmysql.FenceDeferredRotation, RotationSessions: []uint64{42}})
		fm.Check(context.Background())
		if fm.SafetyNetPending() || fm.RotationInFlight() {
			t.Fatalf("pending=%v rotationInFlight=%v after the operator confirmed the site", fm.SafetyNetPending(), fm.RotationInFlight())
		}
	})
	t.Run("fence reason ends", func(t *testing.T) {
		rig, _ := deferredRig(t)
		if !rig.fm.RotationInFlight() {
			t.Fatal("RotationInFlight false while the required fence defers")
		}
		rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
		if rig.fm.RotationInFlight() {
			t.Fatal("RotationInFlight stayed true once no fence was owed")
		}
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
		if rig.db.sets != 0 {
			t.Fatalf("sets=%d: the withdrawn fence was still retried", rig.db.sets)
		}
	})
}

// pinFailMysql cannot pin a connection: nothing is sent, and the read
// that would resolve a sent write fails too.
type pinFailMysql struct{ *netMysql }

var errPinFailed = errors.New("pin connection: dial tcp 127.0.0.1:3306: i/o timeout")

func (pinFailMysql) FenceSuperReadOnly(context.Context, internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return internalmysql.FenceOutcome{Kind: internalmysql.FenceProbeFailed}, errPinFailed
}
func (pinFailMysql) IsSuperReadOnly(context.Context) (bool, error) { return false, errPinFailed }

// A fence that sent nothing is a failed fence, not an unconfirmed write:
// no pending write is remembered and the line says it failed.
func TestDoFenceThatSentNothingIsNotUnconfirmed(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 16, 3, 0, 0, 0, time.UTC))
	fm := newTopologyFencingMonitor(pinFailMysql{&netMysql{}}, clk, &TopologyCache{}, nil)
	logs := rotationLogs(fm)
	out := fm.doFence(context.Background(), fenceReasonMismatch)
	if out.Fenced() || out.Sent {
		t.Fatalf("outcome %+v", out)
	}
	if fm.fencePending {
		t.Error("a pending write was remembered although nothing was sent")
	}
	if got := logs.count("super_read_only write outcome is unconfirmed"); got != 0 {
		t.Errorf("logged an unconfirmed write %d times; nothing was sent", got)
	}
	if got := logs.count("SELF-FENCING FAILED: could not set super_read_only"); got != 1 {
		t.Errorf("logged the failed fence %d times, want once", got)
	}
}

// errSROTimeout is a read of super_read_only that does not answer while
// read_only still does.
var errSROTimeout = errors.New("SELECT @@global.super_read_only: i/o timeout")

// errListRotations is a rotation listing that fails after the flags were
// read.
var errListRotations = errors.New("list running master key rotations: Error 3699: Timeout exceeded in regular expression match")

// provenStandbyRig is a fence rig for a standby of iad (the operator names
// pdx active) whose fence the monitor has proven: super_read_only=ON read
// on its last tick.
func provenStandbyRig(t *testing.T) *fenceRig {
	t.Helper()
	rig := newFenceRig(t)
	rig.setOperator(activeIs("pdx"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	if r := rig.fm.Report().Fence; r.State != FenceStateFenced || r.AgeMs != 0 {
		t.Fatalf("report %+v on a super-fenced standby, want a fresh %q", r, FenceStateFenced)
	}
	return rig
}

// A fenced proof is only as fresh as the last read of super_read_only that
// confirmed it. The operator lowers the fence for a follower's rotation
// (read_only stays ON), and the monitor's super_read_only read then fails:
// the read_only=ON answers of its ticks prove nothing about the fence, so
// the report keeps the old proof's age and never dates it after a
// demotion published since.
func TestAReadOnlyReadDoesNotRefreshAFencedProof(t *testing.T) {
	rig := provenStandbyRig(t)
	rig.db.superReadOnly, rig.db.sroErr = false, errSROTimeout
	for i := 1; i <= 3; i++ {
		rig.tick()
		r := rig.fm.Report().Fence
		if r.State == FenceStateFenced && r.AgeMs < int64(i)*5000 {
			t.Fatalf("tick %d: report %+v: a read of read_only alone refreshed the fenced proof (want an age of at least %ds)", i, r, i*5)
		}
	}
}

// Every read that finds super_read_only OFF withdraws an established fenced
// proof, also when what follows it fails: the deferred safety net that
// reads the fence down after mysqld restarted, then cannot list the
// rotations (its precautionary fence sends nothing), and a required fence
// whose write fails on a server it read with the fence down.
func TestAFenceReadDownWithdrawsTheProofWhenTheFenceThenFails(t *testing.T) {
	t.Run("safety net, rotations unknown", func(t *testing.T) {
		m := &netMysql{readOnly: true, superReadOnly: true}
		fm, clk := newSafetyNetMonitor(m, site("pdx"))
		fm.Check(context.Background())
		if got := fm.Report().Fence.State; got != FenceStateFenced {
			t.Fatalf("report: fence state %q on a super-fenced standby, want %q", got, FenceStateFenced)
		}
		// mysqld restarts: down long enough to re-arm the safety net, back
		// read_only=ON with the fence down, and its rotations unlistable.
		m.down = true
		for range 7 {
			clk.Advance(5 * time.Second)
			fm.Check(context.Background())
		}
		m.down, m.superReadOnly, m.rotationsErr = false, false, errListRotations
		clk.Advance(5 * time.Second)
		fm.Check(context.Background())
		if m.sets != 0 {
			t.Fatalf("sets=%d: the precautionary fence wrote to a read-only server whose rotations it could not list", m.sets)
		}
		if !fm.SafetyNetPending() {
			t.Fatal("the safety net settled although its fence was not raised")
		}
		if got := fm.Report().Fence.State; got == FenceStateFenced {
			t.Fatalf("report: fence state %q after the safety net read super_read_only OFF", got)
		}
	})
	t.Run("required fence, write fails", func(t *testing.T) {
		rig := provenStandbyRig(t)
		rig.db.superReadOnly, rig.db.rotationsErr = false, errListRotations
		rig.db.setErr = errors.New("Error 1227: Access denied; you need the SUPER privilege")
		out := rig.fm.doFence(context.Background(), fenceReasonMismatch)
		if out.Fenced() || !out.Probed || out.SuperReadOnly {
			t.Fatalf("outcome %+v, want a failed fence that read super_read_only OFF", out)
		}
		if got := rig.fm.Report().Fence.State; got != FenceStateReadOnly {
			t.Fatalf("report: fence state %q after the fence read super_read_only OFF on a read-only server, want %q", got, FenceStateReadOnly)
		}
	})
}

// A replica's sidecar restarts during a long master key rotation whose
// sessions it cannot list: the startup fence reads read_only=ON and
// super_read_only OFF and, unable to exclude a rotation, sends nothing. The
// operator's startup answer names the other site active. The safety net
// stays pending with no kill armed, so no watchdog check before or after
// the monitor's first tick writes to, or kills, the read-only replica; the
// monitor raises the fence once the rotation can be listed and has ended.
// The independent kill triggers still stand: the server turning writable,
// or a demotion of this site.
func TestStartupReadOnlyFenceWithRotationsUnknownArmsNoKill(t *testing.T) {
	for _, tc := range []struct {
		name string
		// answer is the operator's, at startup and after.
		answer *ActiveSiteAnswer
		// writableAt turns the server writable at that second (0: never).
		writableAt int
		wantKill   bool
	}{
		{"another site active", activeIs("pdx"), 0, false},
		{"another site active, then the server turns writable", activeIs("pdx"), 8, true},
		{"this site demoted", &ActiveSiteAnswer{ActiveSite: "pdx", Demotes: demotionSet("iad", ""), Protocol: FenceProtocol, Accepted: true}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// read_only=ON, the fence down for the rotation, and a write
			// that would wait behind the rotation and give up.
			db := &netMysql{readOnly: true, rotationsErr: errListRotations, setErr: errLockWait}
			killer := &recordingKiller{n: 1}
			fm, clk := newStartupMonitor(db, time.Date(2026, 12, 18, 3, 0, 0, 0, time.UTC), tc.answer)
			fm.WithKiller(killer)
			srv := NewServer(serverNetMysql{db}, ":0", testLogger())
			srv.SetTopology(fm.topology)
			srv.SetFencing(fm)
			cfg := startupConfig(newStartupOperator(t, *tc.answer), testPod)

			settled := srv.RunSafetyNet(context.Background(), cfg)
			if settled || db.sets != 0 {
				t.Fatalf("settled=%v sets=%d: the startup fence wrote to a read-only server whose rotations it could not list", settled, db.sets)
			}
			handOffSafetyNet(srv, fm, settled)
			if !fm.SafetyNetPending() {
				t.Fatal("the safety net was not handed to the monitor")
			}

			// The watchdog runs every second; the monitor's first tick comes
			// at the check interval (5s).
			for sec := 1; sec <= 25; sec++ {
				if sec == tc.writableAt {
					db.readOnly = false
				}
				clk.Advance(time.Second)
				fm.WatchdogCheck(context.Background())
				if sec%5 == 0 {
					fm.Check(context.Background())
				}
				if killer.calls > 0 {
					break
				}
			}
			if !tc.wantKill {
				if killer.calls != 0 || db.sets != 0 {
					t.Fatalf("kills=%d sets=%d: the read-only replica was written to behind the rotation or killed", killer.calls, db.sets)
				}
				// The rotation ends and can be listed: the monitor's next
				// tick raises the fence and settles the net.
				db.rotationsErr, db.setErr = nil, nil
				clk.Advance(5 * time.Second)
				fm.Check(context.Background())
				if !db.superReadOnly || fm.SafetyNetPending() {
					t.Fatalf("superReadOnly=%v pending=%v after the rotation ended", db.superReadOnly, fm.SafetyNetPending())
				}
				if killer.calls != 0 {
					t.Fatalf("killed %d times", killer.calls)
				}
				return
			}
			if killer.calls != 1 {
				t.Fatalf("kills=%d: an independent kill trigger no longer kills when the fence cannot land", killer.calls)
			}
		})
	}
}
