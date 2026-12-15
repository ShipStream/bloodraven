package bloodraven_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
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
		{name: "fraction of a byte", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=1.5"}, wantErr: "must be a byte quantity"},
		{name: "whole fraction", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=1.5Gi"}, wantFlag: "1.5Gi", wantEnv: true},
		{name: "fraction of a byte with a suffix", args: []string{"--set-string", "mysqlDatabase.snapshotMemoryBudget=1.1Mi"}, wantErr: "must be a whole number of bytes"},
		{name: "small fraction of a byte with a suffix", args: []string{"--set", "mysqlDatabase.snapshotMemoryBudget=0.1Mi"}, wantErr: "must be a whole number of bytes"},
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

// flagAcceptsBudget is the operator's rule for --tenant-snapshot-memory-budget
// (byteQuantityFlag.Set in cmd/bloodraven/memlimit.go): a non-negative
// quantity that is a whole number of bytes.
func flagAcceptsBudget(v string) bool {
	q, err := resource.ParseQuantity(strings.TrimSpace(v))
	if err != nil || q.Sign() < 0 {
		return false
	}
	return resource.NewQuantity(q.Value(), resource.BinarySI).Cmp(q) == 0
}

// TestSnapshotMemoryBudgetChartAgreesWithFlag (F11): every value the chart
// renders the operator accepts, so a release Helm installs never has an
// operator that exits at flag parsing. Within the chart's syntax (digits,
// an optional fraction and a suffix) the chart accepts exactly what the
// flag accepts: a fraction is refused only when it is not a whole number
// of bytes. Outside it (exponents, milli) the chart is stricter.
func TestSnapshotMemoryBudgetChartAgreesWithFlag(t *testing.T) {
	requireHelm(t)
	for _, v := range []string{
		"0", "1", "64Mi", "1.5Gi", "0.5Ki", "1.25Ki", "0.0625Ki", "0.03125Ki", "0.0009765625Mi", "1.50Mi", "1.0Mi",
		"1.5k", "2.125M", "1.000001M", "0.5E", "1.1Mi", "0.1Mi", "1.001Ki", "1.0005k", "1.0000001M", "0.3Gi",
		"0.00000095367431640625Ti", "1e3", "100m", "1.5", "-1Mi",
	} {
		t.Run(v, func(t *testing.T) {
			out, err := exec.Command("helm", "template", "test", ".", "--namespace", "operator-system",
				"--set-string", "mysqlDatabase.snapshotMemoryBudget="+v).CombinedOutput()
			chart := err == nil
			if chart && !strings.Contains(string(out), "- --tenant-snapshot-memory-budget="+v+"\n") {
				t.Fatalf("rendered without the flag:\n%s", out)
			}
			flag := flagAcceptsBudget(v)
			if chart && !flag {
				t.Fatalf("the chart renders %q, which the operator's flag refuses", v)
			}
			syntax := !strings.ContainsAny(v, "em-") && v != "1.5"
			fraction := strings.TrimRight(strings.TrimLeft(strings.TrimLeft(v, "0123456789"), "."), "KMGTPEik")
			if syntax && len(fraction) <= 18 && chart != flag {
				t.Fatalf("chart %v, flag %v: the chart refuses a whole number of bytes:\n%s", chart, flag, out)
			}
		})
	}
}
