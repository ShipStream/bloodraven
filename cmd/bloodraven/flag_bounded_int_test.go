package main

import (
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/controller"
)

func TestMysqlDatabaseConcurrencyFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		want    int
		wantErr string
	}{
		{name: "default", want: controller.MysqlDatabaseConcurrentReconcilesDefault},
		{name: "lower bound", args: []string{"--mysqldatabase-max-concurrent-reconciles=1"}, want: 1},
		{name: "upper bound", args: []string{"--mysqldatabase-max-concurrent-reconciles", "64"}, want: 64},
		{name: "eight", args: []string{"--mysqldatabase-max-concurrent-reconciles=8"}, want: 8},
		{name: "zero", args: []string{"--mysqldatabase-max-concurrent-reconciles=0"}, wantErr: "must be between 1 and 64"},
		{name: "negative", args: []string{"--mysqldatabase-max-concurrent-reconciles=-1"}, wantErr: "must be between 1 and 64"},
		{name: "above", args: []string{"--mysqldatabase-max-concurrent-reconciles=65"}, wantErr: "must be between 1 and 64"},
		{name: "not a number", args: []string{"--mysqldatabase-max-concurrent-reconciles=four"}, wantErr: "not an integer"},
		{name: "empty", args: []string{"--mysqldatabase-max-concurrent-reconciles="}, wantErr: "not an integer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("bloodraven", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			workers := registerMysqlDatabaseConcurrencyFlag(fs)
			err := fs.Parse(tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Parse(%q) error = %v, want one containing %q", tc.args, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.args, err)
			}
			if workers.value != tc.want {
				t.Fatalf("Parse(%q) = %d workers, want %d", tc.args, workers.value, tc.want)
			}
		})
	}
}

// An out-of-range value stops the operator with exit code 2 before it reads
// a kubeconfig or starts anything: main() runs in a subprocess.
func TestOperatorRefusesOutOfRangeConcurrencyFlag(t *testing.T) {
	if arg := os.Getenv("BLOODRAVEN_TEST_CONCURRENCY_FLAG"); arg != "" {
		os.Args = []string{"bloodraven", arg}
		main()
		return
	}
	for _, arg := range []string{
		"--mysqldatabase-max-concurrent-reconciles=0",
		"--mysqldatabase-max-concurrent-reconciles=65",
	} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestOperatorRefusesOutOfRangeConcurrencyFlag$")
		cmd.Env = append(os.Environ(), "BLOODRAVEN_TEST_CONCURRENCY_FLAG="+arg, "KUBECONFIG=/nonexistent")
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
			t.Fatalf("%s: exit %v, want code 2: %s", arg, err, out)
		}
		if !strings.Contains(string(out), "must be between 1 and 64") {
			t.Fatalf("%s: output does not name the range: %s", arg, out)
		}
	}
}
