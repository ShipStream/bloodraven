package bloodraven_test

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// TestMysqlDatabaseConcurrencyChart pins the
// --mysqldatabase-max-concurrent-reconciles argument the chart passes
// (cmd/bloodraven/flag_bounded_int.go), the default for values without the
// key (`helm upgrade --reuse-values` from a release before it), and the
// render failure for a value the operator would refuse at start.
func TestMysqlDatabaseConcurrencyChart(t *testing.T) {
	requireHelm(t)
	const flag = "--mysqldatabase-max-concurrent-reconciles="
	for _, tt := range []struct {
		name    string
		args    []string
		want    string
		wantErr string
	}{
		{name: "default", want: "4"},
		{name: "raised", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=8"}, want: "8"},
		{name: "lower bound", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=1"}, want: "1"},
		{name: "upper bound", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=64"}, want: "64"},
		{name: "string", args: []string{"--set-string", "mysqlDatabase.maxConcurrentReconciles=16"}, want: "16"},
		{name: "values of a release before it", args: []string{"--set", "mysqlDatabase=null"}, want: "4"},
		{name: "null key", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=null"}, want: "4"},
		{name: "zero", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=0"}, wantErr: "must be a whole number from 1 to 64"},
		{name: "above", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=65"}, wantErr: "must be a whole number from 1 to 64"},
		{name: "fraction", args: []string{"--set", "mysqlDatabase.maxConcurrentReconciles=2.5"}, wantErr: "must be a whole number from 1 to 64"},
		{name: "junk", args: []string{"--set-string", "mysqlDatabase.maxConcurrentReconciles=four"}, wantErr: "must be a whole number from 1 to 64"},
		{name: "not a map", args: []string{"--set", "mysqlDatabase=7"}, wantErr: "mysqlDatabase must be a map"},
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
			if n := bytes.Count(out, []byte(flag)); n != 1 {
				t.Fatalf("the chart passes %s %d times, want once:\n%s", flag, n, out)
			}
			if !bytes.Contains(out, []byte("- "+flag+tt.want+"\n")) {
				t.Fatalf("the operator's args do not carry %s%s:\n%s", flag, tt.want, out)
			}
		})
	}
}
