package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"
)

// The operator's container memory limit: the chart's downward-API env,
// else cgroup v2, else v1; unknown when neither says.
func TestContainerMemoryLimit(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	v2, v2max, v1 := write("memory.max", "268435456\n"), write("v2-unlimited", "max\n"), write("limit_in_bytes", "536870912\n")
	missing := filepath.Join(dir, "absent")
	env := func(kv map[string]string) func(string) string { return func(k string) string { return kv[k] } }
	for _, tc := range []struct {
		name       string
		env        map[string]string
		files      []string
		want       int64
		wantSource string
		wantErr    bool
	}{
		{"env wins", map[string]string{operatorMemoryLimitEnv: "1073741824"}, []string{v2}, 1 << 30, memoryLimitSourceEnv, false},
		{"cgroup v2", nil, []string{v2, v1}, 256 << 20, memoryLimitSourceCgroup, false},
		{"cgroup v1", nil, []string{missing, v1}, 512 << 20, memoryLimitSourceCgroup, false},
		{"unlimited", nil, []string{v2max, v1}, 0, memoryLimitSourceUnknown, false},
		{"none", nil, []string{missing}, 0, memoryLimitSourceUnknown, false},
		{"bad env", map[string]string{operatorMemoryLimitEnv: "256Mi"}, []string{v2}, 0, "", true},
	} {
		got, source, err := containerMemoryLimit(env(tc.env), []string{operatorMemoryLimitEnv}, tc.files)
		if (err != nil) != tc.wantErr || got != tc.want || source != tc.wantSource {
			t.Errorf("%s: %d %q %v; want %d %q", tc.name, got, source, err, tc.want, tc.wantSource)
		}
	}
	// pitr-download reads its own name first and the operator's as an
	// alias.
	if n, err := pitrMemoryLimit(env(map[string]string{operatorMemoryLimitEnv: "1000"}), []string{v2}); err != nil || n != 1000 {
		t.Errorf("alias: %d %v", n, err)
	}
	if n, err := pitrMemoryLimit(env(map[string]string{operatorMemoryLimitEnv: "1000", "BLOODRAVEN_PITR_MEMORY_LIMIT_BYTES": "2000"}), []string{v2}); err != nil || n != 2000 {
		t.Errorf("pitr name first: %d %v", n, err)
	}
}

// D6: a quarter of the limit, at least 16 MiB, 64 MiB unknown; the flag
// overrides; the soft limit is 90% of a known limit unless GOMEMLIMIT is
// set.
func TestResolveOperatorMemory(t *testing.T) {
	dir := t.TempDir()
	cg := filepath.Join(dir, "memory.max")
	if err := os.WriteFile(cg, []byte("268435456\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	none := filepath.Join(dir, "absent")
	env := func(kv map[string]string) func(string) string { return func(k string) string { return kv[k] } }
	for _, tc := range []struct {
		name       string
		env        map[string]string
		files      []string
		flag       int64
		wantBudget int64
		wantSoft   int64
	}{
		{"chart default 256Mi", nil, []string{cg}, 0, 64 << 20, 268435456 / 10 * 9},
		{"small limit floors at 16Mi", map[string]string{operatorMemoryLimitEnv: "33554432"}, []string{cg}, 0, 16 << 20, 33554432 / 10 * 9},
		{"1Gi", map[string]string{operatorMemoryLimitEnv: "1073741824"}, nil, 0, 256 << 20, 1073741824 / 10 * 9},
		{"unknown", nil, []string{none}, 0, 64 << 20, -1},
		{"flag overrides", nil, []string{cg}, 10 << 20, 10 << 20, 268435456 / 10 * 9},
		{"GOMEMLIMIT leaves the soft limit", map[string]string{"GOMEMLIMIT": "200MiB"}, []string{cg}, 0, 64 << 20, -1},
	} {
		m, err := resolveOperatorMemory(env(tc.env), tc.files, tc.flag)
		if err != nil || m.snapshotBudget != tc.wantBudget || m.soft != tc.wantSoft {
			t.Errorf("%s: budget %d soft %d err %v; want %d %d", tc.name, m.snapshotBudget, m.soft, err, tc.wantBudget, tc.wantSoft)
		}
	}
	if _, err := resolveOperatorMemory(env(map[string]string{operatorMemoryLimitEnv: "x"}), nil, 0); err == nil {
		t.Error("a malformed limit env was accepted")
	}
}

func TestTenantSnapshotBudgetFlag(t *testing.T) {
	for _, tc := range []struct {
		arg     string
		want    int64
		wantErr bool
	}{
		{"64Mi", 64 << 20, false},
		{"100M", 100_000_000, false},
		{"67108864", 64 << 20, false},
		{"0", 0, false},
		{"1.5Gi", 3 << 29, false},
		{"-1", 0, true},
		{"100m", 0, true},
		{"lots", 0, true},
	} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		f := registerTenantSnapshotBudgetFlag(fs)
		err := fs.Parse([]string{"--tenant-snapshot-memory-budget=" + tc.arg})
		if (err != nil) != tc.wantErr || (!tc.wantErr && f.bytes != tc.want) {
			t.Errorf("%s: %d %v; want %d err %v", tc.arg, f.bytes, err, tc.want, tc.wantErr)
		}
	}
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	if f := registerTenantSnapshotBudgetFlag(fs); fs.Parse(nil) != nil || f.bytes != 0 {
		t.Error("the default is not automatic")
	}
}

// The settings are logged once as `operator memory limits` (log schema)
// and the soft limit is applied.
func TestOperatorMemoryApplyLogs(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(prev)
	var buf bytes.Buffer
	m := operatorMemory{limit: 256 << 20, source: memoryLimitSourceEnv, soft: 241591910, snapshotBudget: 64 << 20}
	m.apply(slog.New(slog.NewJSONHandler(&buf, nil)))
	if got := debug.SetMemoryLimit(-1); got != 241591910 {
		t.Fatalf("soft limit %d", got)
	}
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]any{"msg": "operator memory limits", "limitBytes": float64(256 << 20), "softLimitBytes": float64(241591910),
		"snapshotBudgetBytes": float64(64 << 20), "source": "env"} {
		if rec[k] != want {
			t.Errorf("%s = %v, want %v", k, rec[k], want)
		}
	}
}
