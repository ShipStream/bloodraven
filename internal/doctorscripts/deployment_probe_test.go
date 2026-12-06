package doctorscripts

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// leaseSchemaVersionLine is how deployment-probe.sh declares the Lease
// record schemaVersion it reports as readable.
var leaseSchemaVersionLine = regexp.MustCompile(`(?m)^LEASE_RECORD_SCHEMA_VERSION=(\d+)$`)

// TestDeploymentProbeLeaseSchemaVersionMatchesOperator keeps the probe's
// readable flag on the record version the operator decodes: a stale value
// would tell an operator to delete a Lease the running release reads.
func TestDeploymentProbeLeaseSchemaVersionMatchesOperator(t *testing.T) {
	m := leaseSchemaVersionLine.FindStringSubmatch(readScript(t, "deployment-probe.sh"))
	if m == nil {
		t.Fatal("deployment-probe.sh: LEASE_RECORD_SCHEMA_VERSION=<n> not found; update the test with the script")
	}
	_, file, _, _ := runtime.Caller(0)
	src := filepath.Join(filepath.Dir(file), "..", "controller", "deployment_leases.go")
	f, err := parser.ParseFile(token.NewFileSet(), src, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var want string
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range vs.Names {
			if name.Name == "deploymentLeaseRecordSchemaVersion" && i < len(vs.Values) {
				if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.INT {
					want = lit.Value
				}
			}
		}
		return true
	})
	if want == "" {
		t.Fatalf("%s: deploymentLeaseRecordSchemaVersion integer constant not found", src)
	}
	if m[1] != want {
		t.Errorf("deployment-probe.sh LEASE_RECORD_SCHEMA_VERSION=%s, operator reads schemaVersion %s", m[1], want)
	}
}

// TestDeploymentProbeRuns runs the whole probe against a fake kubectl, so a
// change that breaks the script's quoting or a jq program fails here and
// not in an incident (triage.sh and support-bundle.sh only report the probe
// as unavailable).
func TestDeploymentProbeRuns(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", `{
  "metadata": {"name": "lion", "namespace": "orders"},
  "status": {"activeSite": "dc1", "topologyGeneration": 4, "sites": [
    {"name": "dc1", "serverUUID": "3e11fa47-71ca-11e1-9e33-c80aa9429562", "gtidExecuted": "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7", "lastSeenTime": "2026-12-06T10:00:00Z"},
    {"name": "dc2", "serverUUID": "4f22fb58-82db-22f2-af44-d91bb0530673"}]}
}`, false)
	e.rule(t, "get mysqldatabases.shipstream.io -n orders -o json", `{"items": []}`, false)
	e.rule(t, "get leases.coordination.k8s.io -n orders -o json", `{"items": []}`, false)
	out, err := e.run(t, scriptPath("deployment-probe.sh"), "orders", "lion")
	if err != nil {
		t.Fatalf("deployment-probe.sh: %v\n%s", err, out)
	}
	for _, want := range []string{
		`"serverUUID": "3e11fa47-71ca-11e1-9e33-c80aa9429562"`,
		`"gtidExecuted": "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"`,
		"--- Durable deployment Lease records (not leader election) ---",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("deployment-probe.sh output lacks %q:\n%s", want, out)
		}
	}
}
