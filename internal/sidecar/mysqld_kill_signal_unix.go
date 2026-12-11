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
