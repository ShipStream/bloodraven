package sidecar

import (
	"context"
	"log/slog"
	"os"
	"time"
)

const (
	// terminatingKillAfter is how long after SIGTERM a mysqld that was
	// writable at SIGTERM may keep running before the sidecar kills it, if
	// it also stopped answering or this site is demoted
	// (terminationKillDueLocked). When the pod is deleted mysqld receives the
	// same SIGTERM; one that has not exited by then and does not answer is
	// stuck behind a session or I/O, and the failover away from this pod
	// waits for it to stop.
	terminatingKillAfter = 5 * time.Second

	// terminationLingerCap bounds how long the sidecar keeps running after
	// SIGTERM to report that its mysqld stopped. The operator counts (and
	// acknowledges) a termination report only once it has published a
	// demotion of this site, which follows its detection of the lost
	// primary (failureThreshold x pollInterval, about 6s by default); the
	// cap leaves room for a slower detection. No setting gives the sidecar
	// the pod's grace period (60s by default); a grace period under
	// cap + terminationStopMargin ends the linger with the kubelet's SIGKILL
	// instead, and the failover then waits for the lease, as for a force
	// delete.
	terminationLingerCap = 30 * time.Second

	// terminationRepeat is how long the sidecar of a pod that was neither
	// writable at SIGTERM nor the active one repeats that its mysqld
	// stopped, without an acknowledgement: the operator may hold the pod's
	// end against a later promotion, and needs it only once.
	terminationRepeat = 5 * time.Second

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
	// wasActive is whether the operator's latest answer that named an
	// active site named this pod: a later promotion of its site waits for
	// proof that this pod stopped, so its report is repeated like a
	// writable one's although MySQL read read-only at SIGTERM.
	wasActive bool
	// goneSince is when a scan first found no mysqld since SIGTERM.
	goneSince time.Time
	// killTried is set once the termination tried to kill mysqld, and
	// killed once it did.
	killTried bool
	killed    bool
	// gone is whether the latest scan since SIGTERM found no mysqld
	// process. Until one has, reports do not claim mysqld stopped.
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
//   - kills mysqld if MySQL may have been writable at SIGTERM, a mysqld
//     process still runs terminatingKillAfter later, and either its latest
//     probe failed with none answered since or this site is demoted and not
//     fenced. A mysqld that answers is never killed for the termination:
//     only the sidecar may be restarting (a liveness failure), and a healthy
//     primary must not be crashed for it;
//   - once a scan after SIGTERM finds no mysqld process, reports absent (or
//     killed) with Terminating, which the operator takes as proof that this
//     pod's mysqld stopped for good. A killed or absent state from before
//     SIGTERM is not reported as that proof;
//   - repeats that report every second until the operator acknowledges it
//     (AckTerminated naming this pod) or answers without protocol 3. The
//     operator acknowledges it once the Kubernetes API lists the pod as
//     being deleted and, for a pod a later decision rests on, the end is
//     stored; before that only once it has published a demotion of this
//     site;
//   - ends (TerminationDone) when, with no mysqld running, that
//     acknowledgement or protocol 2 answer arrives, or, if MySQL was not
//     writable at SIGTERM and the operator did not name this pod the active
//     one (a follower), terminationRepeat after mysqld stopped; and in any
//     case after terminationLingerCap.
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
	f.term = terminationState{active: true, start: now, wasWritable: f.lastSeenWritable || f.killArmed, wasActive: f.namedActive}
	wasWritable := f.term.wasWritable
	// A kill or absence from before SIGTERM may have been followed by a
	// restarted mysqld; it is no evidence that mysqld stopped for good.
	if isGone(f.fenceState) {
		f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
	}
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
// sidecar's termination. An acknowledgement counts only as the answer to a
// request that reported mysqld stopped, while no mysqld has been seen since.
func (f *FencingMonitor) noteTerminationAnswer(s sentReport, a ActiveSiteAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.term.active {
		return
	}
	if f.pod != "" && a.AckTerminated == f.pod && s.report.Terminating && isGone(s.report.Fence.State) && f.term.gone {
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
	// The scan is a proving operation: the demotion generation read before
	// it binds its result, so a scan that began before the monitor learned
	// a publication does not answer that publication's token; the next
	// round (one second later, or right after the answer that brought the
	// publication) scans again under it.
	st := f.proofStart()
	running, err := checker.MySQLDRunning()
	f.mu.Lock()
	killDue := f.terminationKillDueLocked()
	f.mu.Unlock()
	if err == nil && running && t.wasWritable && !t.killTried && now.Sub(t.start) >= terminatingKillAfter && killDue {
		f.killForTermination(now.Sub(t.start))
		st = f.proofStart()
		running, err = checker.MySQLDRunning()
	}
	gone := err == nil && !running
	f.mu.Lock()
	wasGone := f.term.gone
	f.term.gone = gone
	if gone && !wasGone {
		f.term.goneSince = now
	}
	if !gone {
		// A mysqld runs (again), or absence cannot be verified: what was
		// reported or acknowledged before does not stand.
		f.term.goneReported, f.term.acked = false, false
	}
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
		f.fenceStateAt, f.proofGen = st.at, st.gen
		f.restartedAfterKill = false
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
	if !t.gone || !t.goneReported {
		return false
	}
	switch {
	case t.acked:
		f.finishTermination(terminationDoneAcknowledged)
	case t.legacy:
		f.finishTermination(terminationDoneLegacy)
	case !t.wasWritable && !t.wasActive && now.Sub(t.goneSince) >= terminationRepeat:
		f.finishTermination(terminationDoneNotWritable)
	default:
		return false
	}
	return true
}

// terminationKillDueLocked reports whether a mysqld still running after
// SIGTERM may be killed: its latest probe failed and none answered since
// (it is hung, or stuck in its shutdown), or the operator demotes this site
// and the fence is not proven. A mysqld that answers and is not demoted is
// left alone: the SIGTERM may have been for the sidecar only.
func (f *FencingMonitor) terminationKillDueLocked() bool {
	return f.probeFailed || (f.demoteKnown && !f.fenceState.Proves())
}

// killForTermination kills a mysqld still running terminatingKillAfter
// after SIGTERM, when MySQL may have been writable at SIGTERM.
func (f *FencingMonitor) killForTermination(waited time.Duration) {
	f.killMu.Lock()
	defer f.killMu.Unlock()
	f.mu.Lock()
	f.term.killTried = true
	gen := f.demoteGen
	f.mu.Unlock()
	n, procs, tracked, err := f.killMySQLD()
	if err != nil {
		f.logger.Error("sidecar terminating: could not kill mysqld",
			"site", f.mySite, "reason", "terminating", "processes", n, "error", err)
		return
	}
	f.mu.Lock()
	f.term.killed = n > 0
	f.killedProcs, f.killTracked, f.killGen, f.killState = procs, tracked, gen, FenceStateKilled
	f.killSeq++
	if n == 0 {
		f.killState = FenceStateAbsent
	}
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
