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

// TestDeploymentProbeNonActiveRecovery pins the probe's view of
// spec.deployment.admitDuringNonActiveRecovery (#323): the policy, false
// when the block is absent, and every site other than the active one with
// the fields the operator's waiver reads, a post-restore reclone included.
func TestDeploymentProbeNonActiveRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, spec string
		want       bool
	}{
		{"absent", `{}`, false},
		{"set", `{"deployment": {"admitDuringNonActiveRecovery": true}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", `{
  "metadata": {"name": "lion", "namespace": "orders"},
  "spec": `+tc.spec+`,
  "status": {"activeSite": "dc1", "restoreReclones": {"phase": "Draining", "pending": ["dc3"]},
    "conditions": [{"type": "Bootstrapping", "status": "False", "reason": "BootstrapFailed"}], "sites": [
    {"name": "dc1", "state": "Writable"},
    {"name": "dc2", "state": "ReadOnly", "lastProbeAnswer": "ReadOnly", "replication": "Broken", "recoveryState": "RecoveryBlocked", "divergenceDetectedBy": "OldPrimaryRecovery"},
    {"name": "dc3", "state": "ReadOnly", "replication": "Broken", "sourceConvergenceState": "Pending", "sourceConvergenceReason": "RestorePeerHold"}]}
}`, false)
			e.rule(t, "get mysqldatabases.shipstream.io -n orders -o json", `{"items": []}`, false)
			e.rule(t, "get leases.coordination.k8s.io -n orders -o json", `{"items": []}`, false)
			out, err := e.run(t, scriptPath("deployment-probe.sh"), "orders", "lion")
			if err != nil {
				t.Fatalf("deployment-probe.sh: %v\n%s", err, out)
			}
			start, end := strings.Index(out, "{"), strings.Index(out, "\n}")
			var got struct {
				Admit         *bool `json:"admitDuringNonActiveRecovery"`
				Bootstrapping *struct {
					Reason string `json:"reason"`
				} `json:"bootstrapping"`
				Sites []struct {
					Name                    string `json:"name"`
					LastProbeAnswer         string `json:"lastProbeAnswer"`
					RecoveryState           string `json:"recoveryState"`
					SourceConvergenceReason string `json:"sourceConvergenceReason"`
					RestoreReclonePending   bool   `json:"restoreReclonePending"`
				} `json:"nonActiveSites"`
			}
			if err := json.Unmarshal([]byte(out[start:end+2]), &got); err != nil {
				t.Fatalf("group object: %v\n%s", err, out)
			}
			if got.Admit == nil || *got.Admit != tc.want {
				t.Fatalf("admitDuringNonActiveRecovery = %v, want %v", got.Admit, tc.want)
			}
			if got.Bootstrapping == nil || got.Bootstrapping.Reason != "BootstrapFailed" {
				t.Fatalf("bootstrapping = %+v, want the BootstrapFailed condition", got.Bootstrapping)
			}
			if len(got.Sites) != 2 || got.Sites[0].Name != "dc2" || got.Sites[0].LastProbeAnswer != "ReadOnly" || got.Sites[0].RecoveryState != "RecoveryBlocked" || got.Sites[0].RestoreReclonePending ||
				got.Sites[1].Name != "dc3" || got.Sites[1].SourceConvergenceReason != "RestorePeerHold" || !got.Sites[1].RestoreReclonePending {
				t.Fatalf("nonActiveSites = %+v", got.Sites)
			}
		})
	}
}
