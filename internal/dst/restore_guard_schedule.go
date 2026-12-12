package dst

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
)

// Restore-guard trials (proposals/21-in-place-pitr-staging.md, "The damage
// invariant" and "Retry and crash boundaries"). Each trial runs a real
// MysqlFailoverGroupReconciler, TopologyManagerRunner, and TopologyManager
// over a simulated cluster and API server, interleaving full-instance
// restore write-ahead (jobCreating + status.restoreDamage + durable
// RestoreDamageAnnotation), loader outcomes (Fail, DuplicateLoader, LostJob,
// slow Running pod), status loss, operator crashes at API writes, operator
// restarts, primary mysqld restarts, spec removal, per-schema restore
// attempts, premature acceptance while a loader runs, and authorized exits
// (full-instance repair or explicit restore-accept-damaged acceptance).

// Restore-guard op kinds (generated only into Trial.RestoreGuard.Ops).
const (
	// OpRestoreTrigger writes spec.restoreInPlace for a full-instance
	// restore with a monotonic RFC3339 confirm token.
	OpRestoreTrigger OpKind = "restoreTrigger"
	// OpRestoreLoaderOutcome selects the outcome for the next or active
	// loader Job: K encodes restoreLoaderKind (Fail, DuplicateLoader,
	// LostJob, RunningThenFail, Succeed); N is how many steps the loader
	// pod stays Running before reaching its outcome.
	OpRestoreLoaderOutcome OpKind = "restoreLoaderOutcome"
	// OpRestoreStatusLoss wipes fg.Status = MysqlFailoverGroupStatus{} on
	// the API server, simulating status subresource loss.
	OpRestoreStatusLoss OpKind = "restoreStatusLoss"
	// OpRestoreCrashAtWrite arms the API write interceptor to kill the
	// operator process after N writes; PreApply decides whether the fatal
	// write commits before death; Down is how many steps before restart.
	OpRestoreCrashAtWrite OpKind = "restoreCrashAtWrite"
	// OpRestoreRestartOp stops and restarts the operator process cleanly,
	// rehydrating from the API server.
	OpRestoreRestartOp OpKind = "restoreRestartOperator"
	// OpRestorePrimaryRestart restarts the primary mysqld, resetting
	// offline_mode=false and event_scheduler=ON so TopologyManager.Poll
	// must re-assert both while damaged.
	OpRestorePrimaryRestart OpKind = "restorePrimaryRestart"
	// OpRestoreAcceptDamaged annotates restore-accept-damaged=<originRunID>
	// on the group (either prematurely while a loader pod is still Running,
	// or as the trial's authorized exit once execution is stopped).
	OpRestoreAcceptDamaged OpKind = "restoreAcceptDamaged"
	// OpRestoreRemoveSpec clears spec.restoreInPlace, verifying that
	// removing the spec never clears status.restoreDamage.
	OpRestoreRemoveSpec OpKind = "restoreRemoveSpec"
	// OpRestorePerSchema sets a per-schema spec.restoreInPlace while
	// damaged, verifying it is refused and never clears status.restoreDamage.
	OpRestorePerSchema OpKind = "restorePerSchema"
	// OpRestoreRepair triggers a fresh full-instance repair confirm and
	// arms its loader Job to succeed cleanly (JobComplete=True, succeeded=1,
	// failed=0 + terminal pod).
	OpRestoreRepair OpKind = "restoreRepair"
)

// restoreLoaderKind encodes Op.K for OpRestoreLoaderOutcome.
type restoreLoaderKind int

const (
	loaderFail            restoreLoaderKind = iota // JobFailed=True, failed=1
	loaderDuplicate                                // JobComplete=True, succeeded=2, failed=0
	loaderLost                                     // Job deleted before completion
	loaderRunningThenFail                          // Pod stays Running for N steps, then JobFailed=True
	loaderSucceed                                  // JobComplete=True, succeeded=1, failed=0
)

func (k restoreLoaderKind) String() string {
	switch k {
	case loaderFail:
		return "fail"
	case loaderDuplicate:
		return "duplicateLoader"
	case loaderLost:
		return "lostJob"
	case loaderRunningThenFail:
		return "runningThenFail"
	case loaderSucceed:
		return "succeed"
	default:
		return fmt.Sprintf("unknown(%d)", int(k))
	}
}

// RestoreGuardPlan is the topology and op schedule for one restore-guard trial.
type RestoreGuardPlan struct {
	Enabled bool
	Sites   []string
	// ExitKind is the authorized exit scheduled at HealAt: "repair" or "accept".
	ExitKind string
	Ops      []Op
	// Skip masks Ops for shrinking; nil means all ops are active.
	Skip []bool
}

// ActiveOps returns the ops not masked out by Skip.
func (p RestoreGuardPlan) ActiveOps() []Op {
	if p.Skip == nil {
		return p.Ops
	}
	out := make([]Op, 0, len(p.Ops))
	for i, op := range p.Ops {
		if !p.Skip[i] {
			out = append(out, op)
		}
	}
	return out
}

func (p RestoreGuardPlan) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "  restoreGuard: sites=%v exit=%s\n", p.Sites, p.ExitKind)
	for i, op := range p.Ops {
		masked := ""
		if p.Skip != nil && p.Skip[i] {
			masked = " [masked]"
		}
		fmt.Fprintf(&b, "  g%02d %s%s\n", i, op, masked)
	}
	return b.String()
}

// restoreGuardStream salts the PRNG stream of the restore-guard trials.
const restoreGuardStream = 0x726573746f726567

const (
	restoreGuardWarmup      = 2
	restoreGuardSettleSteps = 18
)

// GenerateRestoreGuardTrial derives a deterministic restore-guard crash-table
// trial from seed.
func GenerateRestoreGuardTrial(seed uint64) Trial {
	rng := rand.New(rand.NewPCG(seed, restoreGuardStream))

	sites := []string{"iad", "pdx"}
	if rng.IntN(100) < 35 {
		sites = []string{"iad", "pdx", "fra"}
	}
	exitKind := "repair"
	if rng.IntN(2) == 0 {
		exitKind = "accept"
	}

	window := 16 + rng.IntN(12)
	healAt := restoreGuardWarmup + window
	at := func(minStep, maxStep int) int {
		if maxStep <= minStep {
			return minStep
		}
		return minStep + rng.IntN(maxStep-minStep)
	}

	// Pick the primary failure mode for the initial loader Job.
	firstOutcomes := []restoreLoaderKind{loaderFail, loaderDuplicate, loaderLost, loaderRunningThenFail}
	firstOutcome := firstOutcomes[rng.IntN(len(firstOutcomes))]
	runSteps := 1 + rng.IntN(2)
	if firstOutcome == loaderRunningThenFail {
		runSteps = 3 + rng.IntN(3)
	}

	ops := []Op{
		{At: restoreGuardWarmup, Kind: OpRestoreLoaderOutcome, K: int(firstOutcome), N: runSteps},
		{At: restoreGuardWarmup, Kind: OpRestoreTrigger},
	}

	// Interleave write-ahead / post-launch API write crashes (hits jobCreating,
	// RestoreDamageAnnotation, Job Create, or status transitions).
	if rng.IntN(100) < 75 {
		ops = append(ops, Op{
			At:       at(restoreGuardWarmup+1, restoreGuardWarmup+7),
			Kind:     OpRestoreCrashAtWrite,
			N:        rng.IntN(6),
			PreApply: rng.IntN(2) == 0,
			Down:     1 + rng.IntN(2),
		})
	}

	// Status loss during or after the loader run (tests durable marker recovery).
	if rng.IntN(100) < 70 {
		ops = append(ops, Op{
			At:   at(restoreGuardWarmup+5, healAt-2),
			Kind: OpRestoreStatusLoss,
		})
	}

	// Operator restarts (rehydrating solely from API server).
	for range 1 + rng.IntN(2) {
		ops = append(ops, Op{
			At:   at(restoreGuardWarmup+3, healAt),
			Kind: OpRestoreRestartOp,
		})
	}

	// Primary mysqld restarts (resets offline_mode & event_scheduler so Poll
	// must re-assert both while damaged).
	if rng.IntN(100) < 65 {
		ops = append(ops, Op{
			At:   at(restoreGuardWarmup+4, healAt),
			Kind: OpRestorePrimaryRestart,
		})
	}

	// Premature acceptance while the loader pod is still Running (N=1 means
	// only annotate if a loader pod is Running, exercising the execution-stopped
	// proof without accidentally accepting the trial early).
	if firstOutcome == loaderRunningThenFail || rng.IntN(100) < 40 {
		ops = append(ops, Op{
			At:   at(restoreGuardWarmup+4, min(restoreGuardWarmup+9, healAt-1)),
			Kind: OpRestoreAcceptDamaged,
			N:    1,
		})
	}

	// Spec removal or per-schema attempt while damaged (neither may clear damage).
	switch rng.IntN(3) {
	case 0:
		ops = append(ops, Op{At: at(restoreGuardWarmup+8, healAt), Kind: OpRestoreRemoveSpec})
	case 1:
		ops = append(ops, Op{At: at(restoreGuardWarmup+8, healAt), Kind: OpRestorePerSchema})
	}

	// Authorized exit at HealAt (after all fault injections end).
	if exitKind == "repair" {
		ops = append(ops, Op{At: healAt, Kind: OpRestoreRepair})
	} else {
		ops = append(ops, Op{At: healAt, Kind: OpRestoreAcceptDamaged})
	}

	sort.SliceStable(ops, func(i, j int) bool { return ops[i].At < ops[j].At })

	return Trial{
		Seed:        seed,
		WarmupPolls: restoreGuardWarmup,
		HealAt:      healAt,
		Polls:       healAt + restoreGuardSettleSteps,
		RestoreGuard: RestoreGuardPlan{
			Enabled:  true,
			Sites:    sites,
			ExitKind: exitKind,
			Ops:      ops,
		},
	}
}
