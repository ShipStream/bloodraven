package dst

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const restoreGuardSweepSeeds = 64

var (
	restoreGuardSweepOnce    sync.Once
	restoreGuardSweepResults []TrialResult
)

func restoreGuardSweep() []TrialResult {
	restoreGuardSweepOnce.Do(func() {
		restoreGuardSweepResults = runBatch(1, restoreGuardSweepSeeds, runtime.GOMAXPROCS(0), GenerateRestoreGuardTrial)
	})
	return restoreGuardSweepResults
}

type restoreGuardCoverage struct {
	trials, failing    int
	writeAheads        int
	statusLosses       int
	operatorRestarts   int
	writeCrashes       int
	primaryRestarts    int
	failedLoaders      int
	duplicateLoaders   int
	lostJobs           int
	acceptWhileRun     int
	repairs, accepts   int
	transitions        map[string]int
	crashKinds         map[string]int
	distinctSignatures int
}

func coverRestoreGuard(results []TrialResult) restoreGuardCoverage {
	c := restoreGuardCoverage{
		transitions: map[string]int{},
		crashKinds:  map[string]int{},
	}
	sigs := map[string]struct{}{}
	for _, r := range results {
		c.trials++
		if r.Failed() {
			c.failing++
		}
		sigs[r.Signature] = struct{}{}
		rg := r.RestoreGuard
		if rg == nil {
			continue
		}
		c.writeAheads += rg.WriteAheads
		c.statusLosses += rg.StatusLosses
		c.operatorRestarts += rg.OperatorRestarts
		c.writeCrashes += rg.WriteCrashes
		c.primaryRestarts += rg.PrimaryRestarts
		c.failedLoaders += rg.FailedLoaders
		c.duplicateLoaders += rg.DuplicateLoaders
		c.lostJobs += rg.LostJobs
		c.acceptWhileRun += rg.AcceptWhileRun
		c.repairs += rg.Repairs
		c.accepts += rg.Accepts
		for k, n := range rg.Transitions {
			c.transitions[k] += n
		}
		for _, k := range rg.CrashKinds {
			c.crashKinds[k]++
		}
	}
	c.distinctSignatures = len(sigs)
	return c
}

func (c restoreGuardCoverage) String() string {
	keys := func(m map[string]int) string {
		names := make([]string, 0, len(m))
		for k := range m {
			names = append(names, k)
		}
		sort.Strings(names)
		parts := make([]string, len(names))
		for i, k := range names {
			parts[i] = fmt.Sprintf("%s=%d", k, m[k])
		}
		return strings.Join(parts, " ")
	}
	return fmt.Sprintf("%d trials (%d failing), %d signatures; writeAheads=%d statusLosses=%d opRestarts=%d writeCrashes=%d primaryRestarts=%d failedLoaders=%d dupLoaders=%d lostJobs=%d acceptWhileRun=%d repairs=%d accepts=%d\n  transitions: %s\n  died at: %s",
		c.trials, c.failing, c.distinctSignatures, c.writeAheads, c.statusLosses, c.operatorRestarts,
		c.writeCrashes, c.primaryRestarts, c.failedLoaders, c.duplicateLoaders, c.lostJobs,
		c.acceptWhileRun, c.repairs, c.accepts, keys(c.transitions), keys(c.crashKinds))
}

// TestDST_RestoreGuardQuick is the CI-speed regression sweep of the Proposal 21
// full-instance restore crash table: any invariant violation across the fixed
// seed range fails the build.
func TestDST_RestoreGuardQuick(t *testing.T) {
	var results []TrialResult
	if os.Getenv("DST_RESTORE_TRIALS") != "" || os.Getenv("DST_RESTORE_START") != "" {
		results = runBatch(uint64(envInt("DST_RESTORE_START", 1)), envInt("DST_RESTORE_TRIALS", restoreGuardSweepSeeds),
			runtime.GOMAXPROCS(0), GenerateRestoreGuardTrial)
	} else {
		results = restoreGuardSweep()
	}
	failures := map[string]uint64{}
	counts := map[string]int{}
	for _, r := range results {
		for _, v := range r.Violations {
			t.Errorf("seed %d: %s", r.Trial.Seed, v)
		}
		if r.Failed() {
			fp := fingerprint(r.Violations)
			if _, ok := failures[fp]; !ok {
				failures[fp] = r.Trial.Seed
			}
			counts[fp]++
		}
	}
	for fp, seed := range failures {
		t.Logf("finding: %s (%d/%d trials, first seed %d)", fp, counts[fp], len(results), seed)
	}
	t.Logf("coverage: %s", coverRestoreGuard(results))
}

// TestRestoreGuardSweep_ReachesCrashTable verifies that the quick sweep
// exercises every major boundary of the Proposal 21 crash table.
func TestRestoreGuardSweep_ReachesCrashTable(t *testing.T) {
	c := coverRestoreGuard(restoreGuardSweep())
	for _, want := range []struct {
		name string
		got  int
	}{
		{"writeAheads", c.writeAheads},
		{"statusLosses", c.statusLosses},
		{"operatorRestarts", c.operatorRestarts},
		{"writeCrashes", c.writeCrashes},
		{"primaryRestarts", c.primaryRestarts},
		{"failedLoaders", c.failedLoaders},
		{"duplicateLoaders", c.duplicateLoaders},
		{"lostJobs", c.lostJobs},
		{"acceptWhileRunning", c.acceptWhileRun},
		{"repairs", c.repairs},
		{"accepts", c.accepts},
	} {
		if want.got == 0 {
			t.Errorf("restore-guard sweep never reached %s across %d seeds", want.name, restoreGuardSweepSeeds)
		}
	}
	t.Logf("coverage: %s", c)
}

// TestRestoreGuardDeterminism verifies that the same seed produces identical
// results across repeated runs, under a shrink mask, and with capture enabled.
func TestRestoreGuardDeterminism(t *testing.T) {
	summary := func(r TrialResult) string {
		rg := *r.RestoreGuard
		rg.Log = nil
		return fmt.Sprintf("%s | %+v | %v", r.Signature, rg, r.Violations)
	}
	maskEveryOther := func(trial Trial) Trial {
		trial.RestoreGuard.Skip = make([]bool, len(trial.RestoreGuard.Ops))
		for i := range trial.RestoreGuard.Skip {
			trial.RestoreGuard.Skip[i] = i%2 == 1
		}
		return trial
	}
	for seed := uint64(1); seed <= 5; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct {
				name string
				gen  func(uint64) Trial
			}{
				{"unmasked", GenerateRestoreGuardTrial},
				{"masked", func(s uint64) Trial { return maskEveryOther(GenerateRestoreGuardTrial(s)) }},
			} {
				a := RunTrial(tc.gen(seed), false, nil)
				b := RunTrial(tc.gen(seed), false, nil)
				if summary(a) != summary(b) {
					t.Fatalf("seed %d (%s): nondeterministic replay:\n  a=%s\n  b=%s", seed, tc.name, summary(a), summary(b))
				}
				c := RunTrial(tc.gen(seed), true, nil)
				if summary(c) != summary(a) {
					t.Fatalf("seed %d (%s): capture mode changed behavior:\n  a=%s\n  c=%s", seed, tc.name, summary(a), summary(c))
				}
			}
		})
	}
}

// TestDST_RestoreGuardRepro replays one restore-guard seed with full step log.
// Usage: DST_RESTORE_SEED=24 go test ./internal/dst -run TestDST_RestoreGuardRepro -v
func TestDST_RestoreGuardRepro(t *testing.T) {
	seedStr := os.Getenv("DST_RESTORE_SEED")
	if seedStr == "" {
		t.Skip("set DST_RESTORE_SEED to replay a restore-guard trial")
	}
	seed, err := strconv.ParseUint(seedStr, 10, 64)
	if err != nil {
		t.Fatalf("bad DST_RESTORE_SEED: %v", err)
	}
	trial := GenerateRestoreGuardTrial(seed)
	t.Logf("trial:\n%s", trial)
	r := RunTrial(trial, true, nil)
	for _, line := range r.RestoreGuard.Log {
		t.Log(line)
	}
	for _, v := range r.Violations {
		t.Logf("VIOLATION: %s", v)
	}
}
