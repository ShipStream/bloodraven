package sidecar

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

func (r *fenceRig) terminated() bool {
	select {
	case <-r.fm.TerminationDone():
		return true
	default:
		return false
	}
}

// A sidecar that received SIGTERM keeps fencing and reporting until the
// operator acknowledges that its pod's mysqld stopped, an operator before
// protocol 3 answers, or the cap; one whose MySQL was not writable stops
// after one report that mysqld stopped.
func TestTermination(t *testing.T) {
	type step struct {
		at       time.Duration // since SIGTERM
		mysqld   bool          // a mysqld process runs
		operator *ActiveSiteAnswer
	}
	ack := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, AckTerminated: testPod}
	noAck := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol}
	legacy := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocolLease}
	cases := []struct {
		name      string
		writable  bool
		mysqldErr error // the process scan fails
		operator  *ActiveSiteAnswer
		mysqldEnd time.Duration // mysqld exits on its own then; 0: never
		wantKills int
		wantState FenceState // last report's fence
		wantDone  time.Duration
		wantWhy   string
	}{
		{name: "writable, exits on its own, acknowledged", writable: true, operator: ack, mysqldEnd: 2 * time.Second,
			wantState: FenceStateAbsent, wantDone: 2 * time.Second, wantWhy: terminationDoneAcknowledged},
		{name: "writable, still running after 5s, killed", writable: true, operator: ack,
			wantKills: 1, wantState: FenceStateKilled, wantDone: 5 * time.Second, wantWhy: terminationDoneAcknowledged},
		{name: "writable, never acknowledged", writable: true, operator: noAck, mysqldEnd: time.Second,
			wantState: FenceStateAbsent, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "writable, operator unreachable", writable: true, operator: nil, mysqldEnd: time.Second,
			wantState: FenceStateAbsent, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "writable, protocol 2 operator", writable: true, operator: legacy, mysqldEnd: 3 * time.Second,
			wantState: FenceStateAbsent, wantDone: 3 * time.Second, wantWhy: terminationDoneLegacy},
		{name: "not writable, one report attempt", writable: false, operator: nil, mysqldEnd: 3 * time.Second,
			wantState: FenceStateAbsent, wantDone: 3 * time.Second, wantWhy: terminationDoneNotWritable},
		{name: "not writable, mysqld outlives the cap, not killed", writable: false, operator: noAck,
			wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "process scan fails", writable: true, operator: ack, mysqldErr: errPIDNamespaceNotShared,
			wantKills: 0, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			rig.fm.WithPod(testPod)
			procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 7}}, err: tc.mysqldErr}
			rig.fm.WithKiller(procs)
			rig.db.readOnly = !tc.writable
			rig.setOperator(activeIs("iad"))
			if !tc.writable {
				rig.setOperator(activeIs("pdx"))
			}
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick()

			start := rig.clk.Now()
			rig.fm.BeginTermination()
			if r := rig.fm.Report(); !r.Terminating {
				t.Fatalf("report after SIGTERM is not terminating: %+v", r)
			}
			rig.setOperator(tc.operator)
			var doneAt time.Duration
			for i := 0; i < 30 && !rig.terminated(); i++ {
				since := rig.clk.Now().Sub(start)
				if tc.mysqldEnd > 0 && since >= tc.mysqldEnd {
					procs.set()
					rig.db.down = true
				}
				rig.fm.OperatorWatchCheck(context.Background())
				if rig.terminated() {
					doneAt = since
					break
				}
				rig.clk.Advance(time.Second)
			}
			if !rig.terminated() {
				t.Fatal("termination never ended")
			}
			if doneAt != tc.wantDone {
				t.Errorf("ended %s after SIGTERM, want %s", doneAt, tc.wantDone)
			}
			if got := procs.killCount(); got != tc.wantKills {
				t.Errorf("kills: %d, want %d", got, tc.wantKills)
			}
			if tc.wantState != "" {
				r := rig.lastReport(t)
				if !r.Terminating || r.Fence.State != tc.wantState || r.Pod != testPod {
					t.Errorf("last report %+v: want terminating, %s, from %s", r, tc.wantState, testPod)
				}
			}
			rig.fm.mu.Lock()
			why := rig.fm.term.reason
			rig.fm.mu.Unlock()
			if why != tc.wantWhy {
				t.Errorf("ended for %q, want %q", why, tc.wantWhy)
			}
		})
	}
}

// A terminating sidecar reports a stopped mysqld only when no mysqld runs:
// the restarted-after-kill exception does not apply.
func TestTerminatingReportsStoppedOnlyWhenNoMySQLDRuns(t *testing.T) {
	rig := newFenceRig(t)
	procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 1}}}
	rig.fm.WithKiller(procs)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	rig.db.down = true
	rig.setOperator(demoteIad("t1"))
	rig.tick()
	rig.fm.WatchdogCheck(context.Background()) // killed
	procs.set(MySQLDProcess{PID: 200, StartTime: 9})
	rig.tick()
	if got := rig.fm.Report().Fence.State; got != FenceStateKilled {
		t.Fatalf("state %q, want killed (restarted after the kill)", got)
	}

	rig.fm.BeginTermination()
	rig.watch()
	if r := rig.fm.Report(); r.Fence.State.Proves() {
		t.Fatalf("a terminating sidecar reports %q while a mysqld runs", r.Fence.State)
	}
	rig.tick() // recheckGone must not restore it either
	if r := rig.fm.Report(); r.Fence.State.Proves() {
		t.Fatalf("the tick restored %q while a mysqld runs during termination", r.Fence.State)
	}
}

// Without an operator lease or a way to see mysqld, nothing can be proven,
// and the termination ends at once.
func TestTerminationEndsAtOnceWhenNothingCanBeProven(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.BeginTermination() // no killer
	if !rig.terminated() {
		t.Error("a sidecar that cannot see mysqld lingered")
	}

	fm := newTestFencingMonitor(&netMysql{}, rig.clk) // no site identity
	fm.WithKiller(&procTable{})
	fm.BeginTermination()
	select {
	case <-fm.TerminationDone():
	default:
		t.Error("a sidecar without an operator lease lingered")
	}
	fm.BeginTermination() // a second call is harmless
}

func TestHandleShutdownSignals(t *testing.T) {
	sigs := make(chan os.Signal, 2)
	terminate := make(chan struct{})
	stopped := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		HandleShutdownSignals(context.Background(), sigs, terminate, func() { close(stopped) }, testLogger())
	}()

	sigs <- syscall.SIGTERM
	select {
	case <-terminate:
	case <-time.After(5 * time.Second):
		t.Fatal("the first signal did not begin termination")
	}
	select {
	case <-stopped:
		t.Fatal("the first signal stopped the sidecar at once")
	case <-time.After(50 * time.Millisecond):
	}
	sigs <- syscall.SIGINT
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the second signal did not stop the sidecar")
	}
	<-done
}

// The daemon keeps serving and fencing after SIGTERM until the operator
// acknowledges that the pod's mysqld stopped, then stops.
func TestRunDaemonLingersUntilTheOperatorAcknowledges(t *testing.T) {
	var mu sync.Mutex
	allowAck := false
	var terminatingReports int
	operator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer := ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol}
		if rep, ok := ParseSidecarReport(r.URL.Query()); ok && rep.Terminating && isGone(rep.Fence.State) {
			mu.Lock()
			terminatingReports++
			if allowAck {
				answer.AckTerminated = rep.Pod
			}
			mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(answer)
	}))
	defer operator.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	cfg := &Config{
		PodName:           testPod,
		ListenAddr:        ln.Addr().String(),
		BloodravenAddress: operator.Listener.Addr().String(),
		LeaseTimeout:      time.Hour,
		PeerCheckInterval: time.Hour,
		MySite:            "iad",
		PodNamespace:      "default",
		FailoverGroup:     "orders",
	}
	terminate := make(chan struct{})
	procs := &procTable{} // mysqld already exited
	done := make(chan error, 1)
	go func() {
		// The safety net clears the fence on the active site, so MySQL is
		// writable at SIGTERM.
		done <- runDaemon(context.Background(), cfg, &daemonFakeMySQL{}, testLogger(), daemonOptions{
			listener: ln, killer: procs, terminate: terminate,
		})
	}()
	waitFor(t, func() bool { code, _ := daemonGet(t, base, "/livez"); return code == http.StatusOK }, "the HTTP server")

	close(terminate)
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return terminatingReports > 0
	}, "a report that mysqld stopped")
	select {
	case err := <-done:
		t.Fatalf("the daemon stopped before the operator acknowledged: %v", err)
	default:
	}
	if code, _ := daemonGet(t, base, "/livez"); code != http.StatusOK {
		t.Fatalf("/livez = %d while terminating, want 200", code)
	}

	mu.Lock()
	allowAck = true
	mu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runDaemon: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the daemon did not stop after the operator acknowledged")
	}
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestProcKillerNamesProcessesByStartTime(t *testing.T) {
	root := t.TempDir()
	write := func(pid int, comm, stat string) {
		dir := filepath.Join(root, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if stat != "" {
			if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Field 22 is starttime; the command name may hold spaces and ')'.
	write(10, "mysqld", "10 (mysqld) S 1 10 10 0 -1 4194560 100 0 0 0 5 3 0 0 20 0 30 0 123456 1000 50 18446744073709551615\n")
	write(11, "mysqld", "11 (my) sqld) S 1 11 11 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 777 0 0\n")
	write(12, "mysqld", "") // no stat: start time unknown
	write(13, "bash", "13 (bash) S 1 13 13 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 5 0 0\n")

	k := &ProcKiller{Proc: root}
	procs, err := k.MySQLDProcesses()
	if err != nil {
		t.Fatal(err)
	}
	want := []MySQLDProcess{{PID: 10, StartTime: 123456}, {PID: 11, StartTime: 777}, {PID: 12}}
	if !reflect.DeepEqual(procs, want) {
		t.Fatalf("processes %+v, want %+v", procs, want)
	}

	var signalled []int
	k.signal = func(pid int) error {
		signalled = append(signalled, pid)
		if pid == 11 {
			return errProcessGone
		}
		return nil
	}
	killed, err := k.KillMySQLDProcesses()
	if err != nil {
		t.Fatal(err)
	}
	if want := []MySQLDProcess{{PID: 10, StartTime: 123456}, {PID: 12}}; !reflect.DeepEqual(killed, want) {
		t.Fatalf("killed %+v, want %+v (11 had exited)", killed, want)
	}
	if running, err := k.MySQLDRunning(); err != nil || !running {
		t.Fatalf("MySQLDRunning = %v, %v", running, err)
	}

	empty := t.TempDir()
	write2 := filepath.Join(empty, "20")
	if err := os.MkdirAll(write2, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(write2, "comm"), []byte("bash\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	k = &ProcKiller{Proc: empty}
	if procs, err := k.MySQLDProcesses(); err != nil || len(procs) != 0 {
		t.Fatalf("no mysqld: %+v, %v", procs, err)
	}
	if killed, err := k.KillMySQLDProcesses(); err != nil || len(killed) != 0 {
		t.Fatalf("no mysqld to kill: %+v, %v", killed, err)
	}
}
