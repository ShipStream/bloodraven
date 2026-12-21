package sidecar

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// MySQLDKiller ends the local mysqld when it must be fenced and its
// super_read_only write does not land: a hung or stopped mysqld (SIGSTOP, a
// long I/O stall) answers nothing, and the statements its clients queued run
// the moment it resumes, before any SQL fence can. SIGKILL ends even a
// stopped process without letting it run again.
//
// KillMySQLD returns how many mysqld processes it signalled. Zero with a nil
// error means none was running.
type MySQLDKiller interface {
	KillMySQLD() (int, error)
}

// MySQLDProcessChecker is optionally implemented by a MySQLDKiller to inspect
// whether any mysqld process is currently running without signalling it.
type MySQLDProcessChecker interface {
	MySQLDRunning() (bool, error)
}

// MySQLDProcess identifies one mysqld process: its pid and its start time
// (field 22 of /proc/<pid>/stat, in clock ticks since boot), so a pid the
// kernel reuses for a later mysqld is not mistaken for the one killed.
type MySQLDProcess struct {
	PID       int
	StartTime uint64
}

// MySQLDProcessLister is optionally implemented by a MySQLDKiller to list
// the running mysqld processes, and the ones it killed, by identity. The
// monitor uses it to tell the mysqld it killed from one the container
// started afterwards, which booted read_only=ON and must not be killed
// again (no kill loop under a standing demotion).
type MySQLDProcessLister interface {
	MySQLDProcesses() ([]MySQLDProcess, error)
	KillMySQLDProcesses() ([]MySQLDProcess, error)
}

// ProcKiller finds mysqld in /proc and sends it SIGKILL. It needs the pod's
// containers to share one process namespace (shareProcessNamespace, which
// the operator sets on every MySQL pod) and the sidecar to run as mysqld's
// user, which the operator also renders.
type ProcKiller struct {
	// Proc is the procfs root; "" means /proc.
	Proc string
	// signal sends SIGKILL; nil means the platform's kill(2).
	signal func(pid int) error
}

var errPIDNamespaceNotShared = errors.New("cannot verify mysqld absence: PID namespace does not appear shared")

// scan calls visit for every mysqld process in /proc other than this one.
//
// Only a process that vanished while it was being read (ENOENT, ESRCH) is
// skipped. Any other failure to read a process's comm or stat (permissions,
// I/O) is returned, after the scan visited what it could: an unreadable
// process may be mysqld, so the scan proves nothing about absence.
func (k *ProcKiller) scan(visit func(p MySQLDProcess)) error {
	root := k.Proc
	if root == "" {
		root = "/proc"
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("list processes: %w", err)
	}
	self := os.Getpid()
	otherPIDs := 0
	var errs []error
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		otherPIDs++
		dir := filepath.Join(root, e.Name())
		comm, err := os.ReadFile(filepath.Join(dir, "comm"))
		if err != nil {
			if !processVanished(err) {
				errs = append(errs, fmt.Errorf("inspect pid %d: %w", pid, err))
			}
			continue
		}
		if string(bytes.TrimSpace(comm)) != "mysqld" {
			continue
		}
		start, err := processStartTime(dir)
		if err != nil {
			// Still visited: a mysqld whose identity cannot be read is
			// still a running mysqld.
			errs = append(errs, fmt.Errorf("inspect mysqld pid %d: %w", pid, err))
		}
		visit(MySQLDProcess{PID: pid, StartTime: start})
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	// Seeing no mysqld proves nothing when this process appears isolated
	// in its own PID namespace (own PID is 1 on real /proc, or no other
	// PIDs exist in /proc at all).
	if (k.Proc == "" && self == 1) || otherPIDs == 0 {
		return errPIDNamespaceNotShared
	}
	return nil
}

// processVanished reports whether a /proc read failed because the process
// exited meanwhile.
func processVanished(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || isESRCH(err)
}

// processStartTime reads field 22 (starttime) of <dir>/stat. It is 0 (an
// unknown start, which matches any process with the same pid) when the
// process vanished meanwhile or the file does not have that shape (a test
// procfs); another read error is returned.
func processStartTime(dir string) (uint64, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "stat"))
	if err != nil {
		if processVanished(err) {
			return 0, nil
		}
		return 0, err
	}
	// The command name (field 2) is in parentheses and may contain spaces
	// or parentheses itself: count fields from the last ')'.
	i := bytes.LastIndexByte(raw, ')')
	if i < 0 {
		return 0, nil
	}
	fields := strings.Fields(string(raw[i+1:]))
	// fields[0] is field 3 (state), so starttime (22) is fields[19].
	if len(fields) < 20 {
		return 0, nil
	}
	v, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, nil
	}
	return v, nil
}

// MySQLDProcesses implements MySQLDProcessLister. The error is non-nil when
// the scan cannot prove that the list is complete; the processes it found
// are returned with it.
func (k *ProcKiller) MySQLDProcesses() ([]MySQLDProcess, error) {
	var procs []MySQLDProcess
	err := k.scan(func(p MySQLDProcess) { procs = append(procs, p) })
	if errors.Is(err, errPIDNamespaceNotShared) && len(procs) > 0 {
		// A running mysqld is found whatever the namespace check says.
		err = nil
	}
	return procs, err
}

// MySQLDRunning implements MySQLDProcessChecker. A mysqld found is running
// whatever else the scan could not read; none found is only an answer when
// the scan was complete.
func (k *ProcKiller) MySQLDRunning() (bool, error) {
	procs, err := k.MySQLDProcesses()
	if len(procs) > 0 {
		return true, nil
	}
	return false, err
}

// KillMySQLD implements MySQLDKiller.
func (k *ProcKiller) KillMySQLD() (int, error) {
	killed, err := k.KillMySQLDProcesses()
	return len(killed), err
}

// KillMySQLDProcesses implements MySQLDProcessLister: it sends SIGKILL to
// every mysqld and returns the processes it signalled. Zero with a nil error
// means none was running. An incomplete scan is an error even when it
// killed something: it does not prove that no mysqld is left.
func (k *ProcKiller) KillMySQLDProcesses() ([]MySQLDProcess, error) {
	signal := k.signal
	if signal == nil {
		signal = sigkill
	}
	var killed []MySQLDProcess
	var errs []error
	scanErr := k.scan(func(p MySQLDProcess) {
		if err := signal(p.PID); err != nil {
			if errors.Is(err, errProcessGone) {
				return
			}
			errs = append(errs, fmt.Errorf("kill mysqld pid %d: %w", p.PID, err))
			return
		}
		killed = append(killed, p)
	})
	if scanErr != nil && !(errors.Is(scanErr, errPIDNamespaceNotShared) && len(killed) > 0) {
		errs = append(errs, scanErr)
	}
	if len(errs) > 0 {
		return killed, errors.Join(errs...)
	}
	return killed, nil
}
