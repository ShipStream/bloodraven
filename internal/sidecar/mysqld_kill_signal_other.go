//go:build !unix

package sidecar

import "errors"

var errProcessGone = errors.New("process exited")

// errKillUnsupported is returned where the platform has no kill(2).
var errKillUnsupported = errors.New("killing mysqld is not supported on this platform")

func sigkill(int) error { return errKillUnsupported }

func isESRCH(error) bool { return false }
