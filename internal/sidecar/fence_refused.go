package sidecar

import (
	"errors"
	"syscall"
)

// fenceWriteRefused reports whether a fence write failed because nothing
// listens on mysqld's port: the dial was refused. The sidecar reaches mysqld
// over TCP on loopback (127.0.0.1:3306); a unix socket with no listener
// fails with the same errno, so both transports are covered. A connection
// that was accepted and then got no answer is not a refusal: that is a hung
// mysqld, and it is killed.
func fenceWriteRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// spareRefusedMySQLD decides whether the watchdog must not kill mysqld after
// its required fence write failed with err. It reports true when the write
// was refused and a mysqld process runs (or the sidecar cannot tell): a
// mysqld with no listener takes no application writes. It is booting, which
// the operator's launcher starts with --read-only=ON (and on a first boot
// the image's datadir initialization runs with networking off, which a kill
// can leave half done, crash-looping until a human acts), or it is shutting
// down. The fence state is left as it is, unproven, and the watchdog writes
// the fence again on its next tick: super_read_only=ON lands as soon as
// mysqld answers, and that is the normal fenced proof.
//
// It reports false, and the caller kills as before, when no mysqld process
// runs (the kill records the absent state and signals nothing), when a
// process this monitor already killed is still listed (a survivor of its
// own SIGKILL is not booting; the kill is sent again, as before), and when
// the write failed any other way, a timeout above all. The caller has
// already applied restartSuppressed.
func (f *FencingMonitor) spareRefusedMySQLD(reason string, err error) bool {
	if !fenceWriteRefused(err) || f.killer == nil {
		return false
	}
	if running, known, survivor := f.scanMySQLD(); survivor || (known && !running) {
		return false
	}
	f.mu.Lock()
	gen := f.demoteGen
	first := f.refusedSpareReason != reason || f.refusedSpareGen != gen
	f.refusedSpareReason, f.refusedSpareGen = reason, gen
	f.mu.Unlock()
	if first {
		f.logger.Warn("SELF-FENCING: mysqld refuses connections (booting or stopping); not killing it, fencing again when it answers",
			"site", f.mySite, "reason", reason, "error", err)
	}
	return true
}

// refusedSpareQuiet reports whether the watchdog already spared a refusing
// mysqld under this demotion and reason, so its per-second fence attempt is
// not logged again while mysqld boots.
func (f *FencingMonitor) refusedSpareQuiet(reason string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refusedSpareReason == reason && f.refusedSpareGen == f.demoteGen
}

// clearRefusedSpare ends a spared episode once a fence write lands.
func (f *FencingMonitor) clearRefusedSpare() {
	f.mu.Lock()
	f.refusedSpareReason, f.refusedSpareGen = "", 0
	f.mu.Unlock()
}

// scanMySQLD looks for mysqld processes without signalling them. known is
// false when the killer cannot scan, or the scan could not prove that none
// runs. survivor is whether a listed process is one this monitor's latest
// kill signalled (sameProcess).
func (f *FencingMonitor) scanMySQLD() (running, known, survivor bool) {
	switch k := f.killer.(type) {
	case MySQLDProcessLister:
		procs, err := k.MySQLDProcesses()
		if len(procs) == 0 {
			return false, err == nil, false
		}
		f.mu.Lock()
		survivor = f.killTracked && !noneKilled(procs, f.killedProcs)
		f.mu.Unlock()
		return true, true, survivor
	case MySQLDProcessChecker:
		running, err := k.MySQLDRunning()
		if running {
			return true, true, false
		}
		return false, err == nil, false
	}
	return false, false, false
}
