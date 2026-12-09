package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/shipstream/bloodraven/internal/backupmeta"
)

// #270: the namespace directory a PVC dump goes into is created
// group-writable with the setgid bit, past the umask, so a backup Job
// running as another UID in the volume's group can still write its own
// dump and stamp beside the first one's.
func TestEnsureNamespaceDir(t *testing.T) {
	mount := t.TempDir()
	key := "sub/ns_orders/nightly-1" + backupmeta.StampSuffix
	if err := ensureNamespaceDir(mount, key); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(mount, "sub", "ns_orders"))
	if err != nil {
		t.Fatal(err)
	}
	if got := fi.Mode() & (fs.ModePerm | fs.ModeSetgid); got != namespaceDirMode {
		t.Fatalf("mode %v, want %v", got, fs.FileMode(namespaceDirMode))
	}

	// An existing directory is left as its creator made it.
	existing := filepath.Join(mount, "ns_billing")
	if err := os.Mkdir(existing, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := ensureNamespaceDir(mount, "ns_billing/nightly-1"+backupmeta.StampSuffix); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(existing); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("existing directory changed: %v %v", fi.Mode(), err)
	}

	// A legacy location has no namespace directory.
	if err := ensureNamespaceDir(mount, "legacy/nightly-1"+backupmeta.StampSuffix); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(mount, "legacy")); !os.IsNotExist(err) {
		t.Fatalf("a legacy location created a directory: %v", err)
	}

	// The directory cannot be created outside the mount through a symlink.
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(mount, "escape")); err != nil {
		t.Fatal(err)
	}
	if err := ensureNamespaceDir(mount, "escape/ns_x/nightly-1"+backupmeta.StampSuffix); err == nil {
		t.Fatal("created a namespace directory through a symlink out of the mount")
	}
}
