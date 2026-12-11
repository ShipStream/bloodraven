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
	var errs []error
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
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
	return killed, nil
}
