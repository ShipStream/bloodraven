package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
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
		{"1000m", 1, false},
		{"1e3", 1000, false},
		{".5Ki", 512, false},
		{"5.", 5, false},
		{"+1Mi", 1 << 20, false},
		{"0e999999999", 0, false},
		{"0.00000095367431640625Ti", 1 << 20, false},
		{"9223372036854775807", math.MaxInt64, false},
		{"7.999999999999999999132638262011596452794037759304046630859375Ei", math.MaxInt64, false},
		{"9E", 9e18, false},
		// ParseQuantity clamps 2^63 bytes and more to MaxInt64.
		{"8Ei", 0, true},
		{"100Ei", 0, true},
		{"9.5E", 0, true},
		{"1e19", 0, true},
		{"9223372036854775808", 0, true},
		{"7.9999999999999999991326382620115964527940377593040466308593751Ei", 0, true},
		{"1.1Mi", 0, true},
		{"1500m", 0, true},
		// ParseQuantity does not return for this one.
		{"1e-999999999", 0, true},
		{"1e9999999999", 0, true},
		{"-0", 0, true},
		{".", 0, true},
		{"+", 0, true},
		{"1KiB", 0, true},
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

// byteQuantityInputs is the curated and generated inputs of the parity
// tests: every suffix and exponent form, fractions that are and are not a
// whole number of bytes (long exact binary fractions among them), and
// values on both sides of MaxInt64.
func byteQuantityInputs() []string {
	in := []string{
		"0", "1", "64Mi", "1.5Gi", "0.5Ki", "1.25Ki", "0.0625Ki", "0.0009765625Mi", "1.50Mi", "1.0Mi", "1.5k", "2.125M",
		"0.5E", "1.1Mi", "0.1Mi", "1.001Ki", "1.0005k", "0.3Gi", "0.00000095367431640625Ti", "1e3", "1E3", "1e+3",
		"1e-3", "1000m", "100m", "1n", "1u", "1.5", "1.0", "5.", ".5Ki", "+1Mi", "-1Mi", "-0", ".", "+", "", "Ki",
		"lots", "1KiB", "1e", "8Ei", "9Ei", "9E", "9.5E", "10E", "1e18", "1e19", "9223372036854775807",
		"9223372036854775808", "99999999999999999999", "0009223372036854775807", "9223372036854775.807k",
		"7.999999999999999999132638262011596452794037759304046630859375Ei",
		"7.9999999999999999991326382620115964527940377593040466308593751Ei",
		"8388607.9999999999990905052982270717620849609375Ti",
		"0.999999999999999999132638262011596452794037759304046630859375Ei", "0e999999999", "1e-999999999",
		"1e999999999", "1e1234567890", " 64Mi ",
	}
	rng := rand.New(rand.NewPCG(400, 9))
	digits := func(n int) string {
		var b strings.Builder
		for range n {
			b.WriteByte(byte('0' + rng.IntN(10)))
		}
		return b.String()
	}
	suffixes := []string{"", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei", "n", "u", "m", "k", "M", "G", "T", "P", "E"}
	for range 1500 {
		var b strings.Builder
		if rng.IntN(10) == 0 {
			b.WriteString("+")
		}
		suffix := suffixes[rng.IntN(len(suffixes))]
		switch rng.IntN(4) {
		case 0: // short integer
			b.WriteString(digits(1 + rng.IntN(4)))
		case 1: // long integer, near and past the limit
			b.WriteString(digits(15 + rng.IntN(6)))
		case 2: // random fraction
			b.WriteString(digits(rng.IntN(3)) + "." + digits(1+rng.IntN(25)))
		case 3: // an exact binary fraction r/2^j, j up to 64
			j := 1 + rng.IntN(64)
			r := new(big.Int).SetUint64(rng.Uint64())
			r.Lsh(r, 64).Or(r, new(big.Int).SetUint64(rng.Uint64()))
			r.Mod(r, new(big.Int).Lsh(big.NewInt(1), uint(j)))
			r.Mul(r, new(big.Int).Exp(big.NewInt(5), big.NewInt(int64(j)), nil))
			frac := fmt.Sprintf("%0*s", j, r.String())
			b.WriteString(digits(rng.IntN(3)) + "." + frac)
			if suffix == "" || !strings.HasSuffix(suffix, "i") {
				suffix = []string{"Ki", "Mi", "Gi", "Ti", "Pi", "Ei"}[rng.IntN(6)]
			}
		}
		if rng.IntN(5) == 0 {
			suffix = fmt.Sprintf("e%d", rng.IntN(41)-20)
		}
		b.WriteString(suffix)
		in = append(in, b.String())
	}
	return in
}

// TestParseWholeBytesMatchesKubernetes: the flag's parser agrees with
// resource.ParseQuantity's exact value (AsDec) wherever ParseQuantity is
// exact: a quantity it refuses is refused; an accepted one has its value;
// one refused as not whole has a fraction; one refused as too large is
// above MaxInt64. The flag is stricter only where the grammar note says
// (a minus sign, no digit) and where ParseQuantity is not exact (it clamps
// a binary quantity of 2^63 bytes or more to MaxInt64, and computes 10^n
// for an exponent of any size, so long exponents are not compared).
func TestParseWholeBytesMatchesKubernetes(t *testing.T) {
	maxInt64 := new(big.Rat).SetInt64(math.MaxInt64)
	for _, v := range byteQuantityInputs() {
		trimmed := strings.TrimSpace(v)
		if i := strings.LastIndexAny(trimmed, "eE"); i >= 0 && i < len(trimmed)-1 && len(trimmed)-i > 4 {
			continue // ParseQuantity computes 10^n
		}
		got, err := parseWholeBytes(v)
		q, qerr := resource.ParseQuantity(trimmed)
		if qerr != nil {
			if err == nil {
				t.Errorf("%q: accepted as %d, ParseQuantity refuses it: %v", v, got, qerr)
			}
			continue
		}
		exact, ok := new(big.Rat).SetString(q.AsDec().String())
		if !ok {
			t.Fatalf("%q: %s", v, q.AsDec())
		}
		// ParseQuantity's clamp: a binary quantity reading MaxInt64 may be
		// any value from 2^63 - 1 bytes up, whole or not.
		clamped := strings.HasSuffix(trimmed, "i") && exact.Cmp(maxInt64) == 0
		switch {
		case err == nil:
			if exact.Cmp(new(big.Rat).SetInt64(got)) != 0 {
				t.Errorf("%q: %d, ParseQuantity reads %s", v, got, exact.RatString())
			}
		case errors.Is(err, errNotByteQuantity):
			if !strings.HasPrefix(trimmed, "-") && strings.ContainsAny(trimmed, "0123456789") {
				t.Errorf("%q: refused as malformed, ParseQuantity reads %s", v, exact.RatString())
			}
		case errors.Is(err, errNotWholeBytes):
			if exact.IsInt() && !clamped {
				t.Errorf("%q: refused as not whole, ParseQuantity reads %s", v, exact.RatString())
			}
		case errors.Is(err, errByteQuantityHuge):
			if exact.Cmp(maxInt64) < 0 || exact.Cmp(maxInt64) == 0 && !clamped {
				t.Errorf("%q: refused as too large, ParseQuantity reads %s", v, exact.RatString())
			}
		default:
			t.Errorf("%q: %v", v, err)
		}
	}
}

// TestTenantSnapshotBudgetChartParity (#400): the chart's validation of
// mysqlDatabase.snapshotMemoryBudget (bloodraven.byteQuantityError in the
// chart's _helpers.tpl) refuses exactly what this flag refuses, for the
// same reason, so Helm never installs an operator that exits at flag
// parsing and never refuses a budget the operator would take. One render
// of a scratch chart that includes the real helpers judges every input.
func TestTenantSnapshotBudgetChartParity(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("helm is required for the chart parity test in CI: %v", err)
		}
		t.Skip("helm is required for the chart parity test")
	}
	helpers, err := os.ReadFile(filepath.Join("..", "..", "charts", "bloodraven", "templates", "_helpers.tpl"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, content string) {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	inputs := byteQuantityInputs()
	values, err := json.Marshal(map[string]any{"inputs": inputs})
	if err != nil {
		t.Fatal(err)
	}
	write("Chart.yaml", "apiVersion: v2\nname: parity\nversion: 0.0.0\n")
	write("values.yaml", string(values))
	write("templates/_helpers.tpl", string(helpers))
	write("templates/verdicts.yaml", "{{- range $i, $v := .Values.inputs }}\n# {{ $i }}={{ include \"bloodraven.byteQuantityError\" $v }}\n{{- end }}\n")
	out, err := exec.Command("helm", "template", "parity", dir).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	verdicts := map[int]string{}
	for _, line := range strings.Split(string(out), "\n") {
		var i int
		var why string
		if n, _ := fmt.Sscanf(line, "# %d=", &i); n == 1 {
			_, why, _ = strings.Cut(line, "=")
			verdicts[i] = why
		}
	}
	if len(verdicts) != len(inputs) {
		t.Fatalf("%d verdicts for %d inputs:\n%s", len(verdicts), len(inputs), out)
	}
	want := map[error]string{
		errNotByteQuantity:  "must be a byte quantity such as 96Mi",
		errNotWholeBytes:    "must be a whole number of bytes",
		errByteQuantityHuge: "must be at most 9223372036854775807 bytes",
	}
	accepted := 0
	for i, v := range inputs {
		_, err := parseWholeBytes(v)
		if err == nil {
			accepted++
		}
		if verdicts[i] != want[err] {
			t.Errorf("%q: chart %q, flag %v", v, verdicts[i], err)
		}
	}
	t.Logf("%d inputs, %d accepted", len(inputs), accepted)
}
