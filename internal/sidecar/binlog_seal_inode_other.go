//go:build !unix

package sidecar

import (
	"fmt"
	"os"
)

func sealInodeIdentity(*os.File) (string, error) {
	return "", fmt.Errorf("binlog inode identity unavailable")
}
