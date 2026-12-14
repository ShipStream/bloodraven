//go:build unix

package sidecar

import (
	"errors"
	"syscall"
)

// errProcessGone is a mysqld that exited between the /proc scan and the
// signal: it needs no kill.
var errProcessGone = errors.New("process exited")

func sigkill(pid int) error {
	err := syscall.Kill(pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return errProcessGone
	}
	return err
}

// isESRCH reports a /proc read of a process that no longer exists.
func isESRCH(err error) bool { return errors.Is(err, syscall.ESRCH) }
