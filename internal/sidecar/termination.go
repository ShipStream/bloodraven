package sidecar

import (
	"context"
	"log/slog"
	"os"
	"time"
)

const (
	// terminatingKillAfter is how long after SIGTERM a mysqld that was
	// writable at SIGTERM may keep running before the sidecar kills it.
	// mysqld receives the same SIGTERM; one that has not exited by then is
	// stuck behind a session or I/O, and the failover away from this pod
	// waits for it to stop.
	terminatingKillAfter = 5 * time.Second

	// terminationLingerCap bounds how long the sidecar keeps running after
	// SIGTERM to report that its mysqld stopped. The plan bounds it by
	// min(20s, terminationGracePeriod-5s); no setting gives the sidecar the
	// pod's grace period, so it uses 20s, and a shorter grace period ends
	// it with the kubelet's SIGKILL instead (the report is then simply cut
	// short, as for a force delete).
	terminationLingerCap = 20 * time.Second

	// terminationStopMargin is how much longer than terminationLingerCap
	// the daemon waits for the monitor before it stops regardless.
	terminationStopMargin = 2 * time.Second
)

// Reasons a termination ends (the log's reason field).
const (
	terminationDoneAcknowledged = "acknowledged"
	terminationDoneLegacy       = "operatorPredatesProtocol3"
	terminationDoneNotWritable  = "notWritable"
	terminationDoneCap          = "lingerCap"
	terminationDoneNoOperator   = "noOperator"
	terminationDoneUnverifiable = "cannotVerifyMySQLDStopped"
)

// terminationState is the sidecar's termination (BeginTermination),
// guarded by FencingMonitor.mu.
type terminationState struct {
	active bool
	start  time.Time
	// wasWritable is whether MySQL may have been writable at SIGTERM: last
	// seen writable, or a kill was armed.
	wasWritable bool
	// killTried is set once the termination tried to kill mysqld, and
	// killed once it did.
	killTried bool
	killed    bool
	// gone is whether the latest check found no mysqld process.
	gone bool
	// goneReported is set once a request carried a report that mysqld
	// stopped (Terminating with absent or killed).
	goneReported bool
	// acked: the operator answered AckTerminated naming this pod. legacy:
	// an operator before protocol 3 answered, which never acknowledges.
	acked  bool
	legacy bool
	done   bool
	// reason is why it ended (terminationDone*).
	reason string
}

// BeginTermination starts the sidecar's termination after SIGTERM. The
// monitor, its watchdog and the HTTP server keep running: the old primary's
// pod is the one a failover waits on, and its sidecar is the only agent
// that can still fence or kill its mysqld and prove it stopped. From now on
// every report says Terminating. The operator watch runs every second and:
//
//   - kills mysqld if MySQL may have been writable at SIGTERM and a mysqld
//     process still runs terminatingKillAfter later;
//   - once no mysqld process runs, reports absent (or killed) with
//     Terminating, which the operator takes as proof that this pod's mysqld
//     stopped for good;
//   - ends (TerminationDone) when the operator acknowledges that report, or
//     answers without protocol 3, or, if MySQL was not writable at SIGTERM,
//     after one attempt to report it; and in any case after
//     terminationLingerCap.
//
// Without an operator lease (no operator or no site identity) or a killer
// that can see mysqld's processes, nothing can be proven, and it ends at
// once. Calling it again does nothing.
func (f *FencingMonitor) BeginTermination() {
	now := f.clock.Now()
	f.mu.Lock()
	if f.term.active || f.term.done {
		f.mu.Unlock()
		return
	}
	f.term = terminationState{active: true, start: now, wasWritable: f.lastSeenWritable || f.killArmed}
	wasWritable := f.term.wasWritable
	f.mu.Unlock()

	f.logger.Info("sidecar terminating: fencing continues until mysqld stops",
		"site", f.mySite, "mysqlWritable", wasWritable, "lingerCap", terminationLingerCap)
	switch {
	case !f.operatorLease():
		f.finishTermination(terminationDoneNoOperator)
	case f.processChecker() == nil:
		f.finishTermination(terminationDoneUnverifiable)
	default:
		wake(f.watchWake)
	}
}

// TerminationDone is closed when a termination begun by BeginTermination
// may end.
func (f *FencingMonitor) TerminationDone() <-chan struct{} { return f.termDone }

// TerminationCap is how long a termination may last at most.
func (f *FencingMonitor) TerminationCap() time.Duration { return terminationLingerCap }

func (f *FencingMonitor) finishTermination(reason string) {
	now := f.clock.Now()
	f.mu.Lock()
	if f.term.done {
		f.mu.Unlock()
		return
	}
	f.term.done = true
	f.term.reason = reason
	start := f.term.start
	f.mu.Unlock()
	close(f.termDone)
	f.logger.Info("sidecar terminating: done", "site", f.mySite, "reason", reason, "lingered", now.Sub(start))
}

// processChecker is the killer's view of running mysqld processes, or nil.
func (f *FencingMonitor) processChecker() MySQLDProcessChecker {
	if c, ok := f.killer.(MySQLDProcessChecker); ok {
		return c
	}
	return nil
}

// noteTerminationReport records that a request carried the report that
// this pod's mysqld stopped.
func (f *FencingMonitor) noteTerminationReport(s sentReport) {
	if !s.sent || !s.report.Terminating || !isGone(s.report.Fence.State) {
		return
	}
	f.mu.Lock()
	if f.term.active {
		f.term.goneReported = true
	}
	f.mu.Unlock()
}

// noteTerminationAnswer records what an operator answer says about this
// sidecar's termination.
func (f *FencingMonitor) noteTerminationAnswer(a ActiveSiteAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.term.active {
		return
	}
	if f.pod != "" && a.AckTerminated == f.pod {
		f.term.acked = true
	}
	if a.Protocol < FenceProtocolPodEvidence {
		f.term.legacy = true
	}
}

// terminationStep advances a termination: it kills a mysqld that outlived
// terminatingKillAfter when MySQL may have been writable at SIGTERM, records
// whether mysqld is gone, and ends the termination when it may. It returns
// true when the termination is over (or was never begun and nothing is to
// do: false then). Called by the operator watch only.
func (f *FencingMonitor) terminationStep() bool {
	f.mu.Lock()
	t := f.term
	f.mu.Unlock()
	if t.done {
		return true
	}
	if !t.active {
		return false
	}
	now := f.clock.Now()
	if now.Sub(t.start) >= terminationLingerCap {
		f.finishTermination(terminationDoneCap)
		return true
	}
	checker := f.processChecker()
	if checker == nil {
		f.finishTermination(terminationDoneUnverifiable)
		return true
	}
	running, err := checker.MySQLDRunning()
	if err == nil && running && t.wasWritable && !t.killTried && now.Sub(t.start) >= terminatingKillAfter {
		f.killForTermination(now.Sub(t.start))
		running, err = checker.MySQLDRunning()
	}
	gone := err == nil && !running
	f.mu.Lock()
	wasGone := f.term.gone
	f.term.gone = gone
	state := f.fenceState
	if gone {
		// No mysqld runs, and the container is not restarted while the
		// pod terminates: report that it stopped.
		if !isGone(f.fenceState) {
			f.fenceState = FenceStateAbsent
			if f.term.killed {
				f.fenceState = FenceStateKilled
			}
		}
		state = f.fenceState
		f.fenceStateAt, f.proofAt = now, now
		f.lastSeenWritable, f.killArmed = false, false
	} else if isGone(f.fenceState) {
		// A mysqld runs (or cannot be verified absent): a terminating
		// sidecar reports a stopped mysqld only when none runs.
		f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
	}
	t = f.term
	f.mu.Unlock()
	if gone && !wasGone {
		f.logger.Info("sidecar terminating: mysqld stopped", "site", f.mySite, "state", state)
	}
	if !t.goneReported {
		return false
	}
	switch {
	case t.acked:
		f.finishTermination(terminationDoneAcknowledged)
	case t.legacy:
		f.finishTermination(terminationDoneLegacy)
	case !t.wasWritable:
		f.finishTermination(terminationDoneNotWritable)
	default:
		return false
	}
	return true
}

// killForTermination kills a mysqld still running terminatingKillAfter
// after SIGTERM, when MySQL may have been writable at SIGTERM.
func (f *FencingMonitor) killForTermination(waited time.Duration) {
	f.killMu.Lock()
	defer f.killMu.Unlock()
	f.mu.Lock()
	f.term.killTried = true
	f.mu.Unlock()
	n, procs, tracked, err := f.killMySQLD()
	if err != nil {
		f.logger.Error("sidecar terminating: could not kill mysqld",
			"site", f.mySite, "reason", "terminating", "processes", n, "error", err)
		return
	}
	f.mu.Lock()
	f.term.killed = n > 0
	f.killedProcs, f.killTracked = procs, tracked
	f.mu.Unlock()
	f.logger.Error("sidecar terminating: killed mysqld still running after SIGTERM",
		"site", f.mySite, "reason", "terminating", "processes", n, "waited", waited)
}

// HandleShutdownSignals turns the process's shutdown signals into the
// sidecar's two-step shutdown: the first SIGTERM or SIGINT closes terminate
// (the daemon begins termination and keeps fencing until it ends), a second
// one calls stop to end at once. It returns after the second signal, or
// when ctx ends.
func HandleShutdownSignals(ctx context.Context, sigs <-chan os.Signal, terminate chan<- struct{}, stop context.CancelFunc, logger *slog.Logger) {
	select {
	case <-ctx.Done():
		return
	case sig := <-sigs:
		logger.Info("received signal, shutting down", "signal", sig)
		close(terminate)
	}
	select {
	case <-ctx.Done():
	case sig := <-sigs:
		logger.Info("received second signal, stopping now", "signal", sig)
		stop()
	}
}

// awaitTermination waits for terminate, begins the monitor's termination,
// and calls stop once it ends or overruns its cap. It returns when ctx ends.
func awaitTermination(ctx context.Context, terminate <-chan struct{}, fm *FencingMonitor, stop context.CancelFunc, logger *slog.Logger) {
	select {
	case <-ctx.Done():
		return
	case <-terminate:
	}
	fm.BeginTermination()
	timer := time.NewTimer(fm.TerminationCap() + terminationStopMargin)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-fm.TerminationDone():
	case <-timer.C:
		logger.Warn("sidecar terminating: termination did not end in time; stopping",
			"cap", fm.TerminationCap())
	}
	stop()
}
