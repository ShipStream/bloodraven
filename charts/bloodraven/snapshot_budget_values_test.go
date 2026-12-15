package bloodraven_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestSnapshotMemoryBudgetChart pins what the chart gives the operator for
// the tenant snapshot budget (#400): the container's memory limit through
// the downward API, only when a limit is set (without one the downward API
// would give the node's memory), and --tenant-snapshot-memory-budget only
// when mysqlDatabase.snapshotMemoryBudget is set, rendered as a byte
// quantity the operator accepts.
func TestSnapshotMemoryBudgetChart(t *testing.T) {
	requireHelm(t)
	const flag = "--tenant-snapshot-memory-budget="
	const env = "name: BLOODRAVEN_MEMORY_LIMIT_BYTES"
	valuesFile := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(valuesFile, []byte("mysqlDatabase:\n  snapshotMemoryBudget: 67108864\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	hugeFile := filepath.Join(t.TempDir(), "huge.yaml")
	if err := os.WriteFile(hugeFile, []byte("mysqlDatabase:\n  snapshotMemoryBudget: 1e19\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name     string
		args     []string
		wantFlag string // "" = no flag
		wantEnv  bool
		wantErr  string
	}{
		{name: "default", wantEnv: true},
		{name: "quantity", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=96Mi"}, wantFlag: "96Mi", wantEnv: true},
		{name: "bytes", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=100000000"}, wantFlag: "100000000", wantEnv: true},
		{name: "number in a values file", args: []string{"-f", valuesFile}, wantFlag: "67108864", wantEnv: true},
		{name: "values of a release before it", args: []string{"--set", "mysqlDatabase=null"}, wantEnv: true},
		{name: "no memory limit", args: []string{"--set", "resources.limits.memory=null"}, wantEnv: false},
		{name: "no limits", args: []string{"--set", "resources.limits=null"}, wantEnv: false},
		{name: "no resources", args: []string{"--set", "resources=null"}, wantEnv: false},
		{name: "junk", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=lots"}, wantErr: "must be a byte quantity"},
		{name: "negative", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=-1Mi"}, wantErr: "must be a byte quantity"},
		// The whole rule is pinned against the flag's parser by
		// TestTenantSnapshotBudgetChartParity (cmd/bloodraven); these
		// cases pin that the deployment applies it, to both value kinds.
		{name: "fraction of a byte", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=1.5"}, wantErr: "must be a whole number of bytes"},
		{name: "whole fraction", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=1.5Gi"}, wantFlag: "1.5Gi", wantEnv: true},
		{name: "long exact fraction", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=0.00000095367431640625Ti"}, wantFlag: "0.00000095367431640625Ti", wantEnv: true},
		{name: "fraction of a byte with a suffix", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=1.1Mi"}, wantErr: "must be a whole number of bytes"},
		{name: "small fraction of a byte with a suffix", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=0.1Mi"}, wantErr: "must be a whole number of bytes"},
		{name: "above int64", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=9.5E"}, wantErr: "must be at most 9223372036854775807 bytes"},
		{name: "2^63 bytes", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=8Ei"}, wantErr: "must be at most 9223372036854775807 bytes"},
		{name: "number above int64 in a values file", args: []string{"-f", hugeFile}, wantErr: "must be at most 9223372036854775807 bytes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := append([]string{"template", "test", ".", "--namespace", "operator-system"}, tt.args...)
			out, err := exec.Command("helm", args...).CombinedOutput()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(string(out), tt.wantErr) {
					t.Fatalf("helm template %v: err=%v, want a failure naming %q:\n%s", tt.args, err, tt.wantErr, out)
				}
				return
			}
			if err != nil {
				t.Fatalf("helm template: %v: %s", err, out)
			}
			s := string(out)
			switch n := strings.Count(s, flag); {
			case tt.wantFlag == "" && n != 0:
				t.Fatalf("the chart passes %s without a value set:\n%s", flag, s)
			case tt.wantFlag != "" && !strings.Contains(s, "- "+flag+tt.wantFlag+"\n"):
				t.Fatalf("the operator's args do not carry %s%s:\n%s", flag, tt.wantFlag, s)
			}
			if got := strings.Contains(s, env); got != tt.wantEnv {
				t.Fatalf("memory limit env rendered %v, want %v:\n%s", got, tt.wantEnv, s)
			}
			if tt.wantEnv && !strings.Contains(s, "resourceFieldRef:\n                  containerName: operator\n                  resource: limits.memory") {
				t.Fatalf("the memory limit env does not read the operator container's limits.memory:\n%s", s)
			}
		})
	}
}
