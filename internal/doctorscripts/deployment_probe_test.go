package doctorscripts

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os/exec"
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

// TestDeploymentProbeReportsHolds pins plannedHold to the operator's
// PlannedHoldFrom, including a ManualRecoveryRequired terminal marker of a
// schemaVersion this release does not read: the operator holds automation
// on it (parseHoldMarker), so the probe reports it.
func TestDeploymentProbeReportsHolds(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("deployment-probe.sh needs jq")
	}
	for _, tc := range []struct {
		name, marker string
		want         string // plannedHold as JSON
	}{
		{"strict hold marker", `{"schemaVersion":1,"runID":"r1","outcome":"ManualRecoveryRequired","reason":"ForeignWritable"}`,
			`{"reason":"ForeignWritable","runID":"r1","source":"marker"}`},
		{"hold marker of a newer schemaVersion", `{"schemaVersion":2,"runID":"r1","outcome":"ManualRecoveryRequired","reason":"Novel"}`,
			`{"reason":"","runID":"r1","source":"marker"}`},
		{"non-hold marker of a newer schemaVersion", `{"schemaVersion":2,"runID":"r1","outcome":"Succeeded"}`, `null`},
		{"marker naming no run", `{"schemaVersion":2,"runID":" ","outcome":"ManualRecoveryRequired"}`, `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			fg, err := json.Marshal(map[string]any{"metadata": map[string]any{"name": "lion", "namespace": "orders",
				"annotations": map[string]string{"bloodraven.shipstream.io/planned-failover-terminal": tc.marker}}})
			if err != nil {
				t.Fatal(err)
			}
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", string(fg), false)
			e.rule(t, "get mysqldatabases.shipstream.io -n orders -o json", `{"items":[]}`, false)
			e.rule(t, "get leases.coordination.k8s.io -n orders -o json", `{"items":[]}`, false)
			out, err := e.run(t, scriptPath("deployment-probe.sh"), "orders", "lion")
			if err != nil {
				t.Fatalf("deployment-probe.sh: %v\n%s", err, out)
			}
			start := strings.Index(out, "{")
			end := strings.Index(out, "\n}")
			if start < 0 || end < 0 {
				t.Fatalf("no group object in output:\n%s", out)
			}
			var got struct {
				PlannedHold json.RawMessage `json:"plannedHold"`
			}
			if err := json.Unmarshal([]byte(out[start:end+2]), &got); err != nil {
				t.Fatalf("group object: %v\n%s", err, out)
			}
			var gotV, wantV any
			if err := json.Unmarshal(got.PlannedHold, &gotV); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(tc.want), &wantV); err != nil {
				t.Fatal(err)
			}
			g, _ := json.Marshal(gotV)
			w, _ := json.Marshal(wantV)
			if string(g) != string(w) {
				t.Fatalf("plannedHold = %s, want %s", g, w)
			}
		})
	}
}
