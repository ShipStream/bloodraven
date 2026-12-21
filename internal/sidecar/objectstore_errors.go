package sidecar

import (
	"fmt"
	"io/fs"
	"net/http"
)

// objectStoreError is how the native object store backends (GCS) report a
// failed request. It carries the HTTP status and unwraps to fs.ErrNotExist
// for a missing object and fs.ErrPermission for a refused one, so the
// checks the archiver, pitr-download and the descriptor reader already
// make for S3 and PVC (errors.Is(err, os.ErrNotExist), an HTTPStatusCode()
// of 403) hold for every backend without naming it.
type objectStoreError struct {
	backend, op, key string
	status           int
	err              error
}

func (e *objectStoreError) Error() string {
	if e.key == "" {
		return fmt.Sprintf("%s %s: %v", e.backend, e.op, e.err)
	}
	return fmt.Sprintf("%s %s %s: %v", e.backend, e.op, e.key, e.err)
}

// HTTPStatusCode is the status the service answered with, or 0 when the
// request got no response.
func (e *objectStoreError) HTTPStatusCode() int { return e.status }

func (e *objectStoreError) Unwrap() []error {
	switch e.status {
	case http.StatusNotFound:
		return []error{e.err, fs.ErrNotExist}
	case http.StatusForbidden, http.StatusUnauthorized:
		return []error{e.err, fs.ErrPermission}
	}
	return []error{e.err}
}
