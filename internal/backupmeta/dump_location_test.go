package backupmeta

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestDumpLocation(t *testing.T) {
	for _, tc := range []struct {
		prefix, namespace, name, want, legacy string
	}{
		{"", "orders", "nightly-1", "ns_orders/nightly-1", "nightly-1"},
		{"prod", "orders", "nightly-1", "prod/ns_orders/nightly-1", "prod/nightly-1"},
		{"prod/west", "billing", "a.b", "prod/west/ns_billing/a.b", "prod/west/a.b"},
	} {
		if got := DumpLocation(tc.prefix, tc.namespace, tc.name); got != tc.want {
			t.Errorf("DumpLocation(%q, %q, %q) = %q, want %q", tc.prefix, tc.namespace, tc.name, got, tc.want)
		}
		if got := LegacyDumpLocation(tc.prefix, tc.name); got != tc.legacy {
			t.Errorf("LegacyDumpLocation(%q, %q) = %q, want %q", tc.prefix, tc.name, got, tc.legacy)
		}
		if got := CleanupArtifactName(DumpLocation(tc.prefix, tc.namespace, tc.name)); got != tc.name {
			t.Errorf("last segment %q, want the backup name %q", got, tc.name)
		}
		if namespace, name, ok := ParseDumpDir(NamespaceDir(tc.namespace) + "/" + tc.name); !ok || namespace != tc.namespace || name != tc.name {
			t.Errorf("ParseDumpDir does not read back %s/%s: %q %q %v", tc.namespace, tc.name, namespace, name, ok)
		}
	}
}

func TestParseDumpDir(t *testing.T) {
	for _, tc := range []struct {
		rel             string
		namespace, name string
		ok              bool
	}{
		{"nightly-1", "", "nightly-1", true},
		{"ns_orders/nightly-1", "orders", "nightly-1", true},
		{"", "", "", false},
		{"ns_/nightly-1", "", "", false},
		{"ns_orders/", "", "", false},
		{"ns_orders/a/b", "", "", false},
		{"orders/nightly-1", "", "", false},
		{"binlogs/dc1", "", "", false},
		// A namespace directory on its own is no legacy dump.
		{"ns_orders", "", "", false},
	} {
		namespace, name, ok := ParseDumpDir(tc.rel)
		if namespace != tc.namespace || name != tc.name || ok != tc.ok {
			t.Errorf("ParseDumpDir(%q) = %q, %q, %v; want %q, %q, %v", tc.rel, namespace, name, ok, tc.namespace, tc.name, tc.ok)
		}
	}
}

// The namespace directory can never be the directory of a legacy dump, nor
// the PITR archive's "binlogs": no Kubernetes object name or namespace
// contains "_". A legacy backup's cleanup deletes "<prefix>/<name>/"
// recursively, so a namespace directory that a backup name could spell
// would put every dump of that namespace under it.
func TestNamespaceDirIsNoObjectName(t *testing.T) {
	for _, namespace := range []string{"orders", "binlogs", "a", strings.Repeat("n", 63)} {
		dir := NamespaceDir(namespace)
		if len(validation.IsDNS1123Subdomain(dir)) == 0 || len(validation.IsDNS1123Label(dir)) == 0 {
			t.Errorf("%q is a valid Kubernetes object name", dir)
		}
		if dir == "binlogs" {
			t.Errorf("%q is the PITR archive directory", dir)
		}
	}
}

func TestCheckProfilePrefix(t *testing.T) {
	for _, tc := range []struct {
		prefix string
		ok     bool
	}{
		{"", true},
		{"prod", true},
		{"/prod/orders/", true},
		{"ns_prod/orders", true},
		{"prod/ns_orders", false},
		{"prod/ns_orders/", false},
		{"ns_orders", false},
		{"prod/ns_orders/.", false},
		{"prod//ns_orders", false},
	} {
		if err := CheckProfilePrefix(tc.prefix); (err == nil) != tc.ok {
			t.Errorf("CheckProfilePrefix(%q) = %v, want ok=%v", tc.prefix, err, tc.ok)
		}
	}
}

func TestInNamespaceDir(t *testing.T) {
	for _, tc := range []struct {
		location string
		want     bool
	}{
		{"prod/ns_orders/nightly-1", true},
		{"s3://bucket/prod/ns_orders/nightly-1/", true},
		{"/backups/sub/ns_orders/nightly-1", true},
		{"ns_orders/nightly-1", true},
		{"prod/nightly-1", false},
		{"s3://bucket/nightly-1/", false},
		{"prod/ns_billing/nightly-1", false},
	} {
		if got := InNamespaceDir(tc.location, "orders"); got != tc.want {
			t.Errorf("InNamespaceDir(%q, orders) = %v, want %v", tc.location, got, tc.want)
		}
	}
}
