package sidecar

import (
	"context"
	"encoding/json"
	"fmt"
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
// after one report that mysqld stopped. A mysqld still running 5s after
// SIGTERM is killed only if its probe failed (hung or stuck in shutdown) or
// the site is demoted and not fenced; one that answers is left alone.
func TestTermination(t *testing.T) {
	timedOut := fmt.Errorf("query read_only: %w", context.DeadlineExceeded)
	refused := fmt.Errorf("dial: %w", syscall.ECONNREFUSED)
	ack := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true, AckTerminated: testPod}
	noAck := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true}
	legacy := &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocolLease}
	cases := []struct {
		name      string
		writable  bool
		probeErr  error // the monitor's probe fails after SIGTERM
		demoted   bool  // demoted (and fenced by the watchdog) before SIGTERM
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
		{name: "writable, refused and still running after 5s, killed", writable: true, probeErr: refused, operator: ack,
			wantKills: 1, wantState: FenceStateKilled, wantDone: 5 * time.Second, wantWhy: terminationDoneAcknowledged},
		{name: "writable, hung and still running after 5s, killed", writable: true, probeErr: timedOut, operator: ack,
			wantKills: 1, wantState: FenceStateKilled, wantDone: 5 * time.Second, wantWhy: terminationDoneAcknowledged},
		{name: "writable, answering, never exits: not killed, no proof", writable: true, operator: ack,
			wantState: FenceStateWritable, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "demoted and fenced, still shutting down: not killed", writable: true, demoted: true, operator: ack,
			wantState: FenceStateFenced, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "demoted and fenced, exits", writable: true, demoted: true, operator: ack, mysqldEnd: 3 * time.Second,
			wantState: FenceStateAbsent, wantDone: 3 * time.Second, wantWhy: terminationDoneAcknowledged},
		{name: "writable, never acknowledged", writable: true, operator: noAck, mysqldEnd: time.Second,
			wantState: FenceStateAbsent, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		{name: "writable, operator unreachable", writable: true, operator: nil, mysqldEnd: time.Second,
			wantState: FenceStateAbsent, wantDone: terminationLingerCap, wantWhy: terminationDoneCap},
		// A protocol 2 operator never gets the operator watch's requests:
		// the tick (every 5s) carries the report, and its answer ends it.
		{name: "writable, protocol 2 operator", writable: true, operator: legacy, mysqldEnd: 3 * time.Second,
			wantState: FenceStateAbsent, wantDone: 5 * time.Second, wantWhy: terminationDoneLegacy},
		{name: "not writable, reported for 5s", writable: false, operator: nil, mysqldEnd: 3 * time.Second,
			wantState: FenceStateAbsent, wantDone: 3*time.Second + terminationRepeat, wantWhy: terminationDoneNotWritable},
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
			if tc.operator == legacy {
				rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocolLease})
			}
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick()
			if tc.demoted {
				rig.setOperator(demoteIad("t1"))
				rig.tick() // fences on the demotion
			}

			start := rig.clk.Now()
			rig.fm.BeginTermination()
			if r := rig.fm.Report(); !r.Terminating {
				t.Fatalf("report after SIGTERM is not terminating: %+v", r)
			}
			if tc.probeErr != nil {
				rig.fm.noteProbeFailed(tc.probeErr)
			}
			rig.setOperator(tc.operator)
			var doneAt time.Duration
			sigtermReports := len(rig.reports(t))
			for i := 0; i < 40 && !rig.terminated(); i++ {
				since := rig.clk.Now().Sub(start)
				if tc.mysqldEnd > 0 && since >= tc.mysqldEnd {
					procs.set()
					rig.db.down = true
				}
				if tc.operator == legacy && since > 0 && since%(5*time.Second) == 0 {
					rig.fm.Check(context.Background()) // the tick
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
			if n := len(rig.reports(t)) - sigtermReports; tc.operator == legacy && n != 1 {
				t.Errorf("%d requests to the protocol 2 operator since SIGTERM, want the tick's one", n)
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
			if tc.mysqldEnd == 0 && tc.wantKills == 0 {
				for _, r := range rig.reports(t) {
					if r.Terminating && isGone(r.Fence.State) {
						t.Fatalf("report %+v claims mysqld stopped while it runs", r)
					}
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
	if got := rig.fm.Report().Fence.State; got.Proves() {
		t.Fatalf("state %q while a restarted mysqld runs", got)
	}

	rig.fm.BeginTermination()
	rig.tick() // a tick before the watch's first scan since SIGTERM
	if r := rig.lastReport(t); !r.Terminating || isGone(r.Fence.State) || r.DemoteToken != "" {
		t.Fatalf("the tick reported %+v before any scan since SIGTERM", r)
	}
	rig.watch()
	if r := rig.fm.Report(); r.Fence.State.Proves() {
		t.Fatalf("a terminating sidecar reports %q while a mysqld runs", r.Fence.State)
	}
	rig.tick() // recheckGone must not restore it either
	if r := rig.fm.Report(); r.Fence.State.Proves() {
		t.Fatalf("the tick restored %q while a mysqld runs during termination", r.Fence.State)
	}
}

// A pod writable at SIGTERM keeps reporting that its mysqld stopped, every
// second, until the operator acknowledges it. The operator acknowledges only
// once it has published a demotion of this site, after it detected the loss,
// so the first reports go unacknowledged. The pod the operator named active
// does the same although its MySQL read read-only at SIGTERM (its lease ran
// out, or it was fenced): a later promotion of its site needs the proof. A
// follower repeats it for terminationRepeat only.
func TestTerminationRepeatsTheReportUntilAcknowledged(t *testing.T) {
	const ackFrom = 12 * time.Second // the operator publishes the demotion then
	for _, tc := range []struct {
		name             string
		writable, active bool
	}{{"writable", true, false}, {"read-only, named active", false, true}, {"follower", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			writable := tc.writable || tc.active
			rig := newFenceRig(t)
			rig.fm.WithPod(testPod)
			procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 7}}}
			rig.fm.WithKiller(procs)
			rig.db.readOnly = !tc.writable
			rig.setOperator(activeIs("iad"))
			if tc.active {
				a := activeIs("iad")
				a.ActivePod = testPod
				rig.setOperator(a)
			} else if !writable {
				rig.setOperator(activeIs("pdx"))
			}
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick()
			before := len(rig.reports(t))

			start := rig.clk.Now()
			rig.fm.BeginTermination()
			procs.set() // mysqld exits with the pod
			rig.db.down = true
			noAck := &ActiveSiteAnswer{ActiveSite: "", Protocol: FenceProtocol, Accepted: true}
			ack := &ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true, AckTerminated: testPod}
			var doneAt time.Duration
			for i := 0; i < 40 && !rig.terminated(); i++ {
				since := rig.clk.Now().Sub(start)
				if since >= ackFrom {
					rig.setOperator(ack)
				} else {
					rig.setOperator(noAck)
				}
				rig.fm.OperatorWatchCheck(context.Background())
				if rig.terminated() {
					doneAt = since
					break
				}
				rig.clk.Advance(time.Second)
			}
			gone := 0
			for _, r := range rig.reports(t)[before:] {
				if r.Terminating && r.Fence.State == FenceStateAbsent && r.Pod == testPod {
					gone++
				}
			}
			rig.fm.mu.Lock()
			why := rig.fm.term.reason
			rig.fm.mu.Unlock()
			if writable {
				if doneAt != ackFrom || why != terminationDoneAcknowledged {
					t.Fatalf("ended %s after SIGTERM for %q, want %s for %q", doneAt, why, ackFrom, terminationDoneAcknowledged)
				}
				if want := int(ackFrom/time.Second) + 1; gone != want {
					t.Fatalf("%d reports that mysqld stopped, want one a second until the ack (%d)", gone, want)
				}
				return
			}
			if doneAt != terminationRepeat || why != terminationDoneNotWritable || gone != int(terminationRepeat/time.Second) {
				t.Fatalf("follower: ended %s after SIGTERM for %q after %d reports, want %s with one a second", doneAt, why, gone, terminationRepeat)
			}
		})
	}
}

// An acknowledgement ends the termination only while no mysqld runs, and only
// as the answer to a report that said so: a mysqld found again undoes what
// was reported and acknowledged.
func TestTerminationAckNeedsMySQLDStillGone(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 7}}}
	rig.fm.WithKiller(procs)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	rig.fm.BeginTermination()
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true})

	procs.set() // mysqld exits
	rig.watch()
	if r := rig.lastReport(t); r.Fence.State != FenceStateAbsent {
		t.Fatalf("report %+v, want absent", r)
	}
	procs.set(MySQLDProcess{PID: 300, StartTime: 9}) // a mysqld runs again
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true, AckTerminated: testPod})
	rig.watch()
	if rig.terminated() {
		t.Fatal("an acknowledgement ended the termination while a mysqld runs")
	}
	if r := rig.lastReport(t); isGone(r.Fence.State) {
		t.Fatalf("report %+v claims mysqld stopped while it runs", r)
	}
	procs.set()
	rig.watch()
	if !rig.terminated() {
		t.Fatal("the acknowledgement of a report made while no mysqld runs did not end it")
	}
}

// A SIGTERM for the sidecar alone (a liveness restart) leaves a healthy
// primary running: no kill, and no report that its mysqld stopped.
func TestTerminationSidecarOnlyRestart(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 7}}}
	rig.fm.WithKiller(procs)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	rig.fm.BeginTermination()
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, Accepted: true, AckTerminated: testPod})
	for i := 1; i <= 40 && !rig.terminated(); i++ {
		rig.watch()
		if i%5 == 0 {
			rig.fm.Check(context.Background()) // the tick: mysqld answers, writable
		}
	}
	if !rig.terminated() {
		t.Fatal("the termination did not end at its cap")
	}
	if procs.killCount() != 0 || rig.db.superReadOnly {
		t.Fatalf("a healthy primary was killed (%d) or fenced (%v) on a sidecar-only restart", procs.killCount(), rig.db.superReadOnly)
	}
	for _, r := range rig.reports(t) {
		if r.Terminating && isGone(r.Fence.State) {
			t.Fatalf("report %+v claims mysqld stopped", r)
		}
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
		answer := ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, Accepted: true}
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

	// An unreadable comm (a directory here; a permission or I/O error in
	// production) may hide a running mysqld: the scan proves nothing.
	unreadable := t.TempDir()
	if err := os.MkdirAll(filepath.Join(unreadable, "30", "comm"), 0o755); err != nil {
		t.Fatal(err)
	}
	k = &ProcKiller{Proc: unreadable, signal: func(int) error { return nil }}
	if running, err := k.MySQLDRunning(); err == nil || running {
		t.Fatalf("unreadable comm: running %v, err %v; want an error", running, err)
	}
	if _, err := k.MySQLDProcesses(); err == nil {
		t.Fatal("unreadable comm: MySQLDProcesses proved absence")
	}
	if killed, err := k.KillMySQLDProcesses(); err == nil {
		t.Fatalf("unreadable comm: KillMySQLDProcesses reported %+v without an error", killed)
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

// A terminating sidecar's report that mysqld stopped echoes the demotion's
// token once it learned the demotion of its site (review 4, item 4): the
// termination scan after learning refreshes the proof under the new
// publication, so the operator can accept it on the token. Reports from
// before the publication carry none.
func TestTerminationReportEchoesTheDemotionToken(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 7}}}
	rig.fm.WithKiller(procs)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	before := len(rig.reports(t))

	rig.fm.BeginTermination()
	procs.set() // mysqld exits with the pod
	rig.db.down = true
	rig.setOperator(&ActiveSiteAnswer{Protocol: FenceProtocol, Accepted: true})
	for range 3 {
		rig.watch()
	}
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true})
	rig.watch() // its answer brings the publication
	rig.watch() // this report answers it
	reports := rig.reports(t)[before:]
	for i, r := range reports[:len(reports)-2] {
		if r.DemoteToken != "" {
			t.Fatalf("report %d %+v carries a token before the publication", i, r)
		}
	}
	last := reports[len(reports)-1]
	if !last.Terminating || last.Fence.State != FenceStateAbsent || last.DemoteToken != "t1" || last.Pod != testPod {
		t.Fatalf("report after the publication %+v: want terminating, absent, token t1", last)
	}
}
