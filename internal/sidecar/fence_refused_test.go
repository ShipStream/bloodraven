package sidecar

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

const refusedSpareMsg = "SELF-FENCING: mysqld refuses connections (booting or stopping); not killing it, fencing again when it answers"

// refusedDial is the error the MySQL driver returns when nothing listens on
// 127.0.0.1:3306, as LiveMysql.FenceSuperReadOnly wraps it
// (TestLiveMysqlRefusedFenceWriteIsRecognized pins the real shape).
func refusedDial() error {
	return fmt.Errorf("set super_read_only: %w", &net.OpError{
		Op: "dial", Net: "tcp",
		Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3306},
		Err:  os.NewSyscallError("connect", syscall.ECONNREFUSED),
	})
}

// A fresh group: this site's mysqld still runs the image's first-boot
// initialization (no listener) when the operator's emergency path demotes
// it. The watchdog's fence write is refused; it must not kill the booting
// mysqld (a killed initialization can leave a half-initialized datadir that
// crash-loops), and it must not report a proving state for it. Once mysqld
// answers (read_only=ON from the launcher), the next tick fences it and the
// report proves the demotion's token.
func TestWatchdogSparesABootingMySQLDThatRefusesTheFence(t *testing.T) {
	rig := newFenceRig(t)
	logs := captureMonitorLogs(rig)
	procs := &procTable{procs: []MySQLDProcess{{PID: 42, StartTime: 100}}}
	rig.fm.WithKiller(procs).WithSafetyNet(rig.db)
	rig.fm.ArmSafetyNetBooting()
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})

	rig.db.down, rig.db.downErr = true, refusedDial()
	rig.setOperator(demoteIad("t1"))
	rig.tick() // the probe is refused; the demotion is learned
	for range 5 {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
		if r := rig.fm.Report(); r.Fence.State.Proves() || r.DemoteToken != "" {
			t.Fatalf("report %+v proves a fence on a mysqld that refuses connections", r)
		}
	}
	if got := procs.killCount(); got != 0 {
		t.Fatalf("the watchdog killed a booting mysqld that refused its fence write %d times", got)
	}
	if rig.db.sets == 0 {
		t.Fatal("the watchdog never tried the fence write")
	}
	lines := logs.lines(t, refusedSpareMsg)
	if len(lines) != 1 {
		t.Fatalf("logged %q %d times, want once per demotion and reason", refusedSpareMsg, len(lines))
	}
	if l := lines[0]; l["level"] != "WARN" || l["site"] != "iad" || l["reason"] != fenceReasonDemoted || l["error"] == nil {
		t.Errorf("log record %v: want WARN with site, reason and error", l)
	}

	// mysqld finished booting: it answers read_only=ON.
	rig.db.down, rig.db.readOnly, rig.db.superReadOnly = false, true, false
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the watchdog did not fence mysqld once it answered")
	}
	if r := rig.fm.Report(); r.Fence.State != FenceStateFenced || r.DemoteToken != "t1" {
		t.Fatalf("report %+v once mysqld answered: want fenced with t1", r)
	}
	if got := procs.killCount(); got != 0 {
		t.Errorf("kills: %d, want 0", got)
	}
}

// The control: a mysqld that accepts the connection and answers nothing
// (the write runs out of time) is killed exactly as before, and a refused
// write with no mysqld process left still records the absent proof (the
// kill signals nothing).
func TestWatchdogStillKillsAHungMySQLDAndProvesAnAbsentOne(t *testing.T) {
	hung := fmt.Errorf("set super_read_only: %w", context.DeadlineExceeded)
	for _, tc := range []struct {
		name      string
		writeErr  error
		procs     []MySQLDProcess
		wantKills int
		wantState FenceState // "" (unknown): any state that does not prove
	}{
		{"write times out", hung, []MySQLDProcess{{PID: 42, StartTime: 100}}, 1, FenceStateKilled},
		{"refused, no mysqld runs", refusedDial(), nil, 1, FenceStateAbsent},
		{"refused, mysqld runs", refusedDial(), []MySQLDProcess{{PID: 42, StartTime: 100}}, 0, FenceStateUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			procs := &procTable{procs: tc.procs}
			rig.fm.WithKiller(procs)
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			// A read-only replica whose latest probe answered: the watchdog
			// does not take the hung-probe shortcut, it writes first.
			rig.db.readOnly = true
			rig.setOperator(activeIs("pdx"))
			rig.tick()

			rig.db.down, rig.db.downErr = true, tc.writeErr
			rig.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
			sets := rig.db.sets
			rig.fm.WatchdogCheck(context.Background())
			if rig.db.sets-sets != 1 {
				t.Fatalf("fence writes: %d, want 1", rig.db.sets-sets)
			}
			if got := procs.killCount(); got != tc.wantKills {
				t.Errorf("kills: %d, want %d", got, tc.wantKills)
			}
			got := rig.fm.Report().Fence.State
			if tc.wantState == FenceStateUnknown {
				if got.Proves() {
					t.Errorf("fence state %q proves a fence on a mysqld that refuses connections", got)
				}
			} else if got != tc.wantState {
				t.Errorf("fence state %q, want %q", got, tc.wantState)
			}
		})
	}
}

// The sidecar dials mysqld over TCP on loopback; the real driver's error for
// a port with no listener, and for a unix socket with no listener, must be
// recognized as a refusal through LiveMysql's wrapping.
func TestLiveMysqlRefusedFenceWriteIsRecognized(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("no loopback listener: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	sock := filepath.Join(dir, "mysqld.sock")
	uln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Skipf("no unix listener: %v", err)
	}
	uln.SetUnlinkOnClose(false) // the socket file stays, nothing listens
	_ = uln.Close()

	for name, dsn := range map[string]string{
		"tcp":  "u:p@tcp(" + addr + ")/",
		"unix": "u:p@unix(" + sock + ")/",
	} {
		t.Run(name, func(t *testing.T) {
			m, err := NewLiveMysqlFromDSN(dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = m.db.Close() }()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = m.FenceSuperReadOnly(ctx, internalmysql.FenceRequired)
			if err == nil {
				t.Fatal("the fence write to a closed port succeeded")
			}
			if !fenceWriteRefused(err) {
				t.Fatalf("error %v (%T) is not recognized as a refused connection", err, err)
			}
		})
	}
	if fenceWriteRefused(fmt.Errorf("set super_read_only: %w", context.DeadlineExceeded)) {
		t.Error("a timed-out write is recognized as refused")
	}
}
