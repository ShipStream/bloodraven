package main

import (
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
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
// ("64Mi", "100M", "67108864"); 0 means automatic.
type byteQuantityFlag struct{ bytes int64 }

func (f *byteQuantityFlag) String() string {
	if f == nil {
		return "0"
	}
	return strconv.FormatInt(f.bytes, 10)
}

func (f *byteQuantityFlag) Set(v string) error {
	q, err := resource.ParseQuantity(strings.TrimSpace(v))
	if err != nil {
		return fmt.Errorf("%q is not a byte quantity (for example 64Mi): %w", v, err)
	}
	// Value rounds up: a fraction of a byte ("100m") is refused.
	n := q.Value()
	if q.Sign() < 0 || resource.NewQuantity(n, resource.BinarySI).Cmp(q) != 0 {
		return fmt.Errorf("%q is not a non-negative whole number of bytes", v)
	}
	f.bytes = n
	return nil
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
