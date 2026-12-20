package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"os"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
)

// The container memory limit, read by the operator (the tenant snapshot
// budget and the Go soft memory limit) and by pitr-download (its planner
// budget and soft limit).

// cgroupMemoryFiles are the container's memory limit under cgroup v2 and
// v1.
var cgroupMemoryFiles = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}

// operatorMemoryLimitEnv is the operator container's limits.memory, which
// the chart renders through the downward API when a limit is set.
const operatorMemoryLimitEnv = "BLOODRAVEN_MEMORY_LIMIT_BYTES"

// Where containerMemoryLimit found the limit.
const (
	memoryLimitSourceEnv     = "env"
	memoryLimitSourceCgroup  = "cgroup"
	memoryLimitSourceUnknown = "unknown"
)

// containerMemoryLimit is the container's memory limit in bytes, or 0 when
// none is known: the first of envNames that is set (a rendered limit), else
// the first readable cgroup file. cgroup v2's "max" and v1's page-rounded
// 2^63 mean unlimited. source says which (memoryLimitSource*).
func containerMemoryLimit(getenv func(string) string, envNames, cgroupFiles []string) (limit int64, source string, err error) {
	for _, name := range envNames {
		v := getenv(name)
		if v == "" {
			continue
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			return 0, "", fmt.Errorf("%s=%q: a positive byte count", name, v)
		}
		return n, memoryLimitSourceEnv, nil
	}
	for _, path := range cgroupFiles {
		b, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil || n <= 0 || n >= 1<<62 {
			return 0, memoryLimitSourceUnknown, nil // "max", or v1's unlimited
		}
		return n, memoryLimitSourceCgroup, nil
	}
	return 0, memoryLimitSourceUnknown, nil
}

// softMemoryLimit is the Go soft memory limit a process sets for a known
// container limit: 90% of it, or -1 (leave it) when the limit is unknown or
// GOMEMLIMIT is set. It makes the garbage collector collect harder as the
// heap nears the limit instead of letting garbage grow it into the kernel's
// OOM kill, at the cost of GC CPU when the live heap is that close.
func softMemoryLimit(limit int64, gomemlimit string) int64 {
	if limit <= 0 || gomemlimit != "" {
		return -1
	}
	return limit / 10 * 9
}

// The tenant verification snapshot budget defaults (#400, D6): a quarter of
// the container's memory limit, at least 16 MiB; 64 MiB when the limit is
// unknown. The rest of the operator (informer caches, the topology
// managers, every controller's working set) lives outside it.
const (
	snapshotBudgetLimitShare   = 4 // 1/4 of the limit
	snapshotBudgetFloorBytes   = 16 << 20
	snapshotBudgetUnknownBytes = 64 << 20
)

// defaultSnapshotBudget is the automatic budget for a container limit (0:
// unknown).
func defaultSnapshotBudget(limit int64) int64 {
	if limit <= 0 {
		return snapshotBudgetUnknownBytes
	}
	return max(limit/snapshotBudgetLimitShare, snapshotBudgetFloorBytes)
}

// byteQuantityFlag is a byte count given in Kubernetes quantity syntax
// ("64Mi", "100M", "1.5Gi", "67108864"); 0 means automatic.
type byteQuantityFlag struct{ bytes int64 }

func (f *byteQuantityFlag) String() string {
	if f == nil {
		return "0"
	}
	return strconv.FormatInt(f.bytes, 10)
}

func (f *byteQuantityFlag) Set(v string) error {
	n, err := parseWholeBytes(v)
	if err != nil {
		return fmt.Errorf("%q: %w", v, err)
	}
	f.bytes = n
	return nil
}

// byteQuantityPattern is the quantity syntax parseWholeBytes accepts: the
// Kubernetes quantity grammar without a minus sign (a budget is never
// negative), with at least one digit, and with an exponent of at most nine
// digits. The chart's bloodraven.byteQuantityError validates the same
// pattern with the same arithmetic, so a value the chart renders is one
// the operator accepts and the other way round
// (TestTenantSnapshotBudgetChartParity).
//
// Groups: 1 the integer digits, 3 the fraction digits, 4 the suffix.
var byteQuantityPattern = regexp.MustCompile(`^\+?([0-9]*)(\.([0-9]*))?(Ki|Mi|Gi|Ti|Pi|Ei|[eE][+-]?[0-9]{1,9}|n|u|m|k|M|G|T|P|E)?$`)

var (
	errNotByteQuantity  = errors.New("not a byte quantity (for example 64Mi)")
	errNotWholeBytes    = errors.New("not a whole number of bytes")
	errByteQuantityHuge = fmt.Errorf("more than %d bytes", int64(math.MaxInt64))
)

// parseWholeBytes is the exact byte count of a quantity: an error unless
// it is a whole number of bytes from 0 to MaxInt64.
//
// It does not use resource.ParseQuantity, which is inexact at both ends:
// it clamps a binary quantity of 2^63 bytes or more to MaxInt64 (8Ei is
// accepted as 8Ei - 1 byte), and it computes 10^n for an exponent n of any
// size (1e-999999999 does not return). Here the digits are reduced first:
// with D the significant digits (no leading or trailing zeros) and the
// value D x 10^e x 2^k, a value above MaxInt64 needs e <= 19 and a whole
// value e >= -k >= -60, so the exact arithmetic that follows is on small
// numbers.
func parseWholeBytes(v string) (int64, error) {
	m := byteQuantityPattern.FindStringSubmatch(strings.TrimSpace(v))
	if m == nil || m[1]+m[3] == "" {
		return 0, errNotByteQuantity
	}
	intDigits, fracDigits, suffix := m[1], m[3], m[4]
	var k, e int
	switch suffix {
	case "":
	case "Ki", "Mi", "Gi", "Ti", "Pi", "Ei":
		k = 10 * (1 + strings.Index("KMGTPE", suffix[:1]))
	case "n":
		e = -9
	case "u":
		e = -6
	case "m":
		e = -3
	case "k":
		e = 3
	case "M":
		e = 6
	case "G":
		e = 9
	case "T":
		e = 12
	case "P":
		e = 15
	case "E":
		e = 18
	default:
		exp, err := strconv.Atoi(suffix[1:])
		if err != nil {
			return 0, errNotByteQuantity
		}
		e = exp
	}
	e -= len(fracDigits)
	d := strings.TrimLeft(intDigits+fracDigits, "0")
	if d == "" {
		return 0, nil
	}
	trimmed := strings.TrimRight(d, "0")
	e += len(d) - len(trimmed)
	switch {
	case e > 19:
		return 0, errByteQuantityHuge
	case e < -k:
		// D has no trailing zero: D x 10^e is whole only when 2^k
		// supplies the 2s of 10^-e (and D the 5s).
		return 0, errNotWholeBytes
	}
	digits, ok := new(big.Int).SetString(trimmed, 10)
	if !ok {
		return 0, errNotByteQuantity
	}
	val := new(big.Rat).SetInt(digits)
	pow10 := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(e, -e))), nil))
	if e >= 0 {
		val.Mul(val, pow10)
	} else {
		val.Quo(val, pow10)
	}
	val.Mul(val, new(big.Rat).SetInt(new(big.Int).Lsh(big.NewInt(1), uint(k))))
	if !val.IsInt() {
		return 0, errNotWholeBytes
	}
	if !val.Num().IsInt64() {
		return 0, errByteQuantityHuge
	}
	return val.Num().Int64(), nil
}

func registerTenantSnapshotBudgetFlag(fs *flag.FlagSet) *byteQuantityFlag {
	f := &byteQuantityFlag{}
	fs.Var(f, "tenant-snapshot-memory-budget",
		"bytes the tenant verification snapshots may hold at once, in Kubernetes quantity syntax (for example 64Mi); "+
			"0 (the default) is a quarter of the container's memory limit, at least 16Mi, or 64Mi when the limit is unknown. "+
			"A snapshot that alone exceeds it is not kept (its tenants are re-applied); one that does not fit beside other groups' snapshots waits")
	return f
}

// operatorMemory is the operator process's memory settings.
type operatorMemory struct {
	// limit is the container's memory limit, 0 when unknown; source says
	// where it came from.
	limit  int64
	source string
	// soft is the Go soft memory limit to set, -1 to leave it (unknown
	// limit, or GOMEMLIMIT set).
	soft int64
	// snapshotBudget is the tenant snapshot budget in bytes.
	snapshotBudget int64
}

// resolveOperatorMemory derives the operator's memory settings from its
// environment and the --tenant-snapshot-memory-budget flag (0: automatic).
func resolveOperatorMemory(getenv func(string) string, cgroupFiles []string, budgetFlag int64) (operatorMemory, error) {
	limit, source, err := containerMemoryLimit(getenv, []string{operatorMemoryLimitEnv}, cgroupFiles)
	if err != nil {
		return operatorMemory{}, err
	}
	m := operatorMemory{limit: limit, source: source, soft: softMemoryLimit(limit, getenv("GOMEMLIMIT")), snapshotBudget: budgetFlag}
	if m.snapshotBudget <= 0 {
		m.snapshotBudget = defaultSnapshotBudget(limit)
	}
	return m, nil
}

// apply sets the soft memory limit (unless left alone) and logs the
// settings once: `operator memory limits`.
func (m operatorMemory) apply(logger *slog.Logger) {
	if m.soft > 0 {
		debug.SetMemoryLimit(m.soft)
	}
	soft := debug.SetMemoryLimit(-1)
	if soft == math.MaxInt64 {
		soft = 0 // none
	}
	logger.Info("operator memory limits", "limitBytes", m.limit, "softLimitBytes", soft,
		"snapshotBudgetBytes", m.snapshotBudget, "source", m.source)
}
