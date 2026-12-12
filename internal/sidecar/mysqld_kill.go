package sidecar

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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

// MySQLDRunning implements MySQLDProcessChecker.
func (k *ProcKiller) MySQLDRunning() (bool, error) {
	root := k.Proc
	if root == "" {
		root = "/proc"
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return false, fmt.Errorf("list processes: %w", err)
	}
	self := os.Getpid()
	otherPIDs := 0
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		otherPIDs++
		comm, err := os.ReadFile(filepath.Join(root, e.Name(), "comm"))
		if err == nil && string(bytes.TrimSpace(comm)) == "mysqld" {
			return true, nil
		}
	}
	if (k.Proc == "" && self == 1) || otherPIDs == 0 {
		return false, errors.New("cannot verify mysqld absence: PID namespace does not appear shared")
	}
	return false, nil
}

// KillMySQLD implements MySQLDKiller.
func (k *ProcKiller) KillMySQLD() (int, error) {
	root := k.Proc
	if root == "" {
		root = "/proc"
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return 0, fmt.Errorf("list processes: %w", err)
	}
	signal := k.signal
	if signal == nil {
		signal = sigkill
	}
	self := os.Getpid()
	killed := 0
	otherPIDs := 0
	var errs []error
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		otherPIDs++
		comm, err := os.ReadFile(filepath.Join(root, e.Name(), "comm"))
		if err != nil || string(bytes.TrimSpace(comm)) != "mysqld" {
			continue
		}
		if err := signal(pid); err != nil {
			if errors.Is(err, errProcessGone) {
				continue
			}
			errs = append(errs, fmt.Errorf("kill mysqld pid %d: %w", pid, err))
			continue
		}
		killed++
	}
	if len(errs) > 0 {
		return killed, errors.Join(errs...)
	}
	// Do not report FenceStateAbsent (0, nil) if this process appears isolated
	// in its own PID namespace (own PID is 1 on real /proc, or no other PIDs
	// exist in /proc at all).
	if killed == 0 && ((k.Proc == "" && self == 1) || otherPIDs == 0) {
		return 0, errors.New("cannot verify mysqld absence: PID namespace does not appear shared")
	}
	return killed, nil
}
