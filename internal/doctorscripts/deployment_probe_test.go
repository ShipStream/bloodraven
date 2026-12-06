package doctorscripts

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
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

// fakeProbeKubectl serves the group from $STATE/group.json and empty lists
// for everything else deployment-probe.sh reads.
const fakeProbeKubectl = `#!/usr/bin/env bash
case "$*" in
  *mysqlfailovergroups*) cat "$STATE/group.json" ;;
  *) echo '{"items":[]}' ;;
esac
`

// deployment-probe.sh reports plannedHold exactly when the operator holds
// (controller.PlannedHoldFrom), including a ManualRecoveryRequired marker
// the operator reads only leniently.
func TestDeploymentProbePlannedHoldMatchesOperator(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	mrr := marker("r1", v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, v1beta1.PlannedFailoverReasonExecuteFailed)
	for name, tc := range map[string]struct {
		marker  string
		cond    bool
		holdRun string
		want    string // plannedHold.source, "" for null
	}{
		"no hold":                       {},
		"marker":                        {marker: mrr, want: "marker"},
		"marker of another version":     {marker: strings.Replace(mrr, `"schemaVersion":1`, `"schemaVersion":2`, 1), want: "marker"},
		"blank run id":                  {marker: `{"schemaVersion":2,"runID":" ","outcome":"ManualRecoveryRequired"}`},
		"non-hold marker":               {marker: marker("r1", v1beta1.PlannedFailoverOutcomeSucceeded, "")},
		"status record and its marker":  {marker: mrr, cond: true, holdRun: "r1", want: "status+marker"},
		"condition naming no run":       {cond: true, want: "condition"},
		"status record, another marker": {marker: mrr, cond: true, holdRun: "r2", want: "status"},
	} {
		t.Run(name, func(t *testing.T) {
			fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "orders"}}
			if tc.marker != "" {
				fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: tc.marker}
			}
			if tc.holdRun != "" {
				fg.Status.PlannedFailoverHold = &v1beta1.PlannedFailoverHold{RunID: tc.holdRun}
			}
			if tc.cond {
				fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue}}
			}
			if holds := controller.PlannedHoldFrom(fg) != nil; holds != (tc.want != "") {
				t.Fatalf("the operator holds: %v; the case expects %q", holds, tc.want)
			}
			dir := t.TempDir()
			raw, err := json.Marshal(fg)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "group.json"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(fakeProbeKubectl), 0o755); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", scriptPath("deployment-probe.sh"), "orders", "lion")
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "STATE="+dir)
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("deployment-probe.sh: %v\n%s", err, out)
			}
			// The first JSON document after the header is the group summary.
			body := string(out)
			start := strings.Index(body, "{")
			dec := json.NewDecoder(strings.NewReader(body[start:]))
			var got struct {
				PlannedHold *struct {
					RunID  string `json:"runID"`
					Source string `json:"source"`
				} `json:"plannedHold"`
			}
			if err := dec.Decode(&got); err != nil {
				t.Fatalf("decode: %v\n%s", err, body)
			}
			switch {
			case tc.want == "" && got.PlannedHold != nil:
				t.Fatalf("plannedHold = %+v, want null", *got.PlannedHold)
			case tc.want != "" && (got.PlannedHold == nil || got.PlannedHold.Source != tc.want):
				t.Fatalf("plannedHold = %+v, want source %q", got.PlannedHold, tc.want)
			}
		})
	}
}
