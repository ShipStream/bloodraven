package backupmeta

import (
	"fmt"
	"path"
	"strings"
)

// Dump location layout (#270).
//
// A backup Job writes its dump under the profile's prefix (S3) or subPath
// (PVC) at
//
//	<prefix>/ns_<namespace>/<backup name>
//
// with its stamp beside it at "<prefix>/ns_<namespace>/<backup name>"+StampSuffix.
// The namespace keeps same-name backups of different namespaces that share a
// bucket and prefix apart. The backup name stays the last segment, which
// artifact cleanup and the stamp checks rely on.
//
// Backups created before this layout wrote to "<prefix>/<backup name>". Their
// location is recorded in status.artifactStorage.location and is always read
// from there; nothing derives it again. LegacyDumpLocation exists only so a
// Job re-created for such a backup writes where its status already says.
//
// The namespace directory carries NamespaceDirPrefix because Kubernetes
// object names cannot contain "_": "ns_<namespace>" can never be a legacy
// dump directory (deleting that backup would delete every dump of the
// namespace beneath it), the PITR archive's "binlogs" directory, or another
// name the operator reserves beside the dumps. "_" is also unreserved in
// SigV4 and URL encoding, so mysqlsh and every S3 client spell the key the
// same way.
const NamespaceDirPrefix = "ns_"

// NamespaceDir is the directory of namespace's dumps under a prefix.
func NamespaceDir(namespace string) string {
	return NamespaceDirPrefix + namespace
}

// DumpLocation is the dump location of MysqlBackup namespace/name under
// prefix. prefix is used as given ("" is the bucket or claim root), so each
// backend normalizes it once, the way its readers resolve it.
func DumpLocation(prefix, namespace, name string) string {
	return joinDumpLocation(prefix, NamespaceDir(namespace)+"/"+name)
}

// LegacyDumpLocation is the location a backup Job wrote before the
// namespace directory existed, "<prefix>/<name>". Only the rebuild of a Job
// whose backup already recorded that location uses it.
func LegacyDumpLocation(prefix, name string) string {
	return joinDumpLocation(prefix, name)
}

func joinDumpLocation(prefix, rel string) string {
	if prefix == "" {
		return rel
	}
	return prefix + "/" + rel
}

// InNamespaceDir reports whether location, a recorded dump location (a key,
// an s3:// URL or a PVC path, with or without a trailing "/"), is in
// namespace's namespace directory, i.e. was written in the current layout.
func InNamespaceDir(location, namespace string) bool {
	dir := path.Dir(strings.TrimRight(location, "/"))
	return path.Base(dir) == NamespaceDir(namespace)
}

// ParseDumpDir reads rel, a dump directory relative to a profile prefix, as
// "ns_<namespace>/<name>" or, for a legacy dump, "<name>". namespace is ""
// for a legacy dump. Any other shape (deeper nesting, an empty segment, a
// first segment that is not a namespace directory, a namespace directory
// on its own) is not a dump directory.
func ParseDumpDir(rel string) (namespace, name string, ok bool) {
	first, rest, nested := strings.Cut(rel, "/")
	if !nested {
		if rel == "" || strings.HasPrefix(rel, NamespaceDirPrefix) {
			return "", "", false
		}
		return "", rel, true
	}
	namespace, isNamespace := strings.CutPrefix(first, NamespaceDirPrefix)
	if !isNamespace || namespace == "" || rest == "" || strings.Contains(rest, "/") {
		return "", "", false
	}
	return namespace, rest, true
}

// CheckProfilePrefix refuses a profile prefix (S3) or subPath (PVC) whose
// last segment starts with NamespaceDirPrefix. Such a prefix is itself
// spelled like a namespace directory of its parent: its dumps would sit
// where a profile one level up writes the dumps of that namespace, and a
// standby watching the parent would take them for that profile's dumps. The
// CRD refuses it at admission (BackupStorage); this covers objects stored
// before that rule.
func CheckProfilePrefix(prefix string) error {
	last := path.Base(path.Clean("/" + prefix))
	if strings.HasPrefix(last, NamespaceDirPrefix) {
		return fmt.Errorf("prefix %q ends in the segment %q; segments starting with %q are reserved for the namespace directories of the dumps, so rename that segment", prefix, last, NamespaceDirPrefix)
	}
	return nil
}
