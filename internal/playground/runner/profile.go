package runner

import (
	"fmt"
	"strings"
)

// Profile selects which scenarios run-all executes. The three profiles
// form a strict superset chain: smoke ⊂ release ⊂ full.
//
//   - smoke:  short PR-label/manual subset covering emergency failover,
//     planned switchover, operator restart durability, and reader-stall
//     isolation (~4 scenarios).
//   - release: curated release/nightly subset covering the WISHLIST #32/#43
//     behaviours (emergency failover, planned switchover, operator restart,
//     data integrity, operator kill during failover, self-fencing,
//     network partition, PVC loss/re-bootstrap, old-primary recovery,
//     failover state durability, plain and encrypted backup verification,
//     PITR verification, and the #206 cross-site PITR histories: planned
//     failback without reclone, failback with reclone, lossy failover) plus the issue #115 reader-site behaviours
//     (reader PVC loss and direct-source auto-clone, reader availability
//     through unplanned failover, reader stall isolation, writable-reader
//     fencing, and the source-convergence invariant), and the regressions
//     from the 2026-10-15 chaos round (cooldown retry, hung primary, hung
//     reader, killed clone), and the durable planned-failover claim
//     surviving an operator restart (#235), the paced rollout of a
//     release-driven pod change halting at a bad build (#244), and the
//     re-assert of a primary that fenced itself during an operator outage
//     while its only peer's sidecar was down (#391), and the primary's pod
//     replaced while the other site is down (#417, #423).
//   - full:   every registered scenario (existing run-all behaviour).
type Profile string

const (
	ProfileSmoke   Profile = "smoke"
	ProfileRelease Profile = "release"
	ProfileFull    Profile = "full"
)

// DefaultProfile is used when --profile is not supplied.
const DefaultProfile Profile = ProfileFull

// smokeScenarios is the hard-coded smoke subset. These five scenarios
// exercise the critical path — emergency failover, planned switchover,
// operator restart, reader-stall isolation — plus the playground's own
// storage on a read-only site's node, and complete in roughly 6-9 minutes
// on a warm playground cluster.
var smokeScenarios = map[string]bool{
	"01-clean-primary-kill":                true, // emergency failover, under write load with the RTO measured (#229)
	"02-planned-switchover":                true, // planned switchover (includes reader repoint assertions)
	"02-operator-kill-restart":             true, // operator restart durability
	"42-reader-stall-no-group-degradation": true, // reader stall isolation (issue #115 R4; fast, no clone wait)
	"83-claim-on-read-only-node":           true, // local-path helper pod tolerates the db-readonly taint (#294; about a minute)
}

// releaseScenarios is the hard-coded release/nightly subset. In addition
// to the smoke scenarios, this covers the behaviours called out in
// WISHLIST #32: real MySQL pods/PVCs/Services, DNS/DNSEndpoint, taints,
// planned failover, emergency failover, operator restart, PVC loss and
// re-bootstrap, network partition / self-fencing, old-primary recovery,
// failover state durability across operator restarts, and dedicated RustFS
// backup/PITR verification coverage.
var releaseScenarios = map[string]bool{
	// smoke scenarios (superset)
	"01-clean-primary-kill":                true,
	"02-planned-switchover":                true,
	"02-operator-kill-restart":             true,
	"42-reader-stall-no-group-degradation": true,
	"83-claim-on-read-only-node":           true,
	// additional release scenarios
	"04-data-integrity-on-failover":                true, // data plane correctness
	"05-operator-kill-during-failover":             true, // operator resilience mid-failover
	"06-self-fence-isolated-primary":               true, // taint/DNS self-fencing
	"09-network-partition-self-fence":              true, // NetworkPolicy/partition
	"10-full-bootstrap-after-data-wipe":            true, // PVC loss → re-bootstrap
	"12-old-primary-recovery-no-divergence":        true, // old-primary recovery
	"23-failover-state-durability":                 true, // state survives operator restart
	"30-backup-verification-rustfs":                true, // RustFS backup restore verification
	"30-encrypted-backup-verification-rustfs":      true, // encrypt-upload / decrypt-download operator-image containers
	"31-pitr-verification-rustfs":                  true, // RustFS PITR replay verification
	"37-pitr-planned-failback-no-reclone":          true, // #206: anchored replica-copy era across a planned failback
	"68-pitr-failback-with-reclone":                true, // #206, #264: failback with reclone; an era nobody flushed is archived as the outgoing primary's tail
	"70-pitr-lossy-failover":                       true, // #206, #264: lost set, excludeGtids, the returning old primary's unarchived tail, reissue risk, history reset
	"40-reader-data-loss-reclone":                  true, // reader PVC loss, endpoint shedding, and direct-source auto-clone
	"41-reader-availability-during-failover":       true, // reader keeps serving through unplanned failover, then repoints
	"43-writable-reader-fence":                     true, // writable reader fenced, rejected as target, blocked on divergence
	"44-reader-source-convergence-invariant":       true, // wrong-source reader heals as a poll-loop invariant
	"53-deployment-hold-expiry":                    true, // planned hold deferral and TTL recovery
	"55-deployment-emergency-revocation":           true, // emergency bypass and live lease revocation
	"62-full-restore-fails-after-drop-keeps-peers": true, // damaged primary stays fenced until repair
	// durable planned-failover claim (#235)
	"63-planned-failover-operator-restart-mid-lag": true, // claim rehydrates across an operator restart mid WaitingForLag
	// chaos round 2026-10-15 regressions
	"09-anti-flap-cooldown":                 true, // blocked failover retried at cooldown expiry
	"57-hung-primary-detected-and-fenced":   true, // SIGSTOPped primary: detection, fence on resume, sidecar alive
	"58-hung-reader-does-not-slow-failover": true, // a down site does not slow failover of the others
	"59-killed-clone-never-promoted":        true, // failed clone reported as failed; empty site never promoted
	// paced rollouts (#244)
	"73-paced-rollout-bad-build-halt": true, // a bad release halts at the first group; a good one rolls one group at a time
	// operator outage with the only peer's sidecar down (#391)
	"84-operator-outage-self-fenced-primary-reasserted": true, // a self-fenced lone primary is re-asserted when the operator returns
	// the primary's pod replaced while the other site is down (#417, #423)
	"86-primary-pod-replaced-while-peer-down": true, // clean shutdown lets the replacement in; a lost pod needs confirm-pod-gone
	// authenticated /active-site reports
	"85-forged-aux-reports-rejected": true, // forged and mis-bound reports rejected; no failover from them, fast-path RTO under a sustained flood
}

// Profiles returns the list of valid profile names for CLI help and
// validation.
func Profiles() []Profile {
	return []Profile{ProfileSmoke, ProfileRelease, ProfileFull}
}

// IsValid reports whether p is a recognised profile name.
func (p Profile) IsValid() bool {
	switch p {
	case ProfileSmoke, ProfileRelease, ProfileFull:
		return true
	default:
		return false
	}

}

// SelectForProfile filters the given scenario list to the subset that
// belongs to the requested profile. For ProfileFull (the default) all
// scenarios are returned. Unknown scenario IDs in the profile allowlist
// are silently ignored so that adding new scenarios does not break
// existing profiles.
//
// Quarantined scenarios (Scenario.Quarantine != "") are excluded from
// every batch profile — including full — so a known-failing scenario
// cannot redden the suite or wedge the cluster for later scenarios. They
// remain runnable individually via `run <id>`.
func SelectForProfile(all []Scenario, p Profile) []Scenario {
	if p == ProfileFull || p == "" {
		out := make([]Scenario, 0, len(all))
		for _, s := range all {
			if s.Quarantine == "" {
				out = append(out, s)
			}
		}
		return out
	}
	var allowlist map[string]bool
	switch p {
	case ProfileSmoke:
		allowlist = smokeScenarios
	case ProfileRelease:
		allowlist = releaseScenarios
	default:
		return SelectForProfile(all, ProfileFull)
	}
	var out []Scenario
	for _, s := range all {
		if allowlist[s.ID] && s.Quarantine == "" {
			out = append(out, s)
		}
	}
	return out
}

// SelectByIDs returns the scenarios named by ids (a comma-separated list),
// in the listed order: the explicit list that `run-all --scenarios` runs,
// with the same suite handling as a profile (ResetBeforeRunAll, the
// suite-entry baseline wait, JUnit). An explicitly named scenario is
// selected even when it is quarantined, as `run <id>` would run it. Blank
// entries are skipped; an unknown or repeated ID, or an empty list, is an
// error, so a typo in a CI list fails loudly instead of silently shrinking
// the run.
func SelectByIDs(all []Scenario, ids string) ([]Scenario, error) {
	byID := make(map[string]Scenario, len(all))
	for _, s := range all {
		byID[s.ID] = s
	}
	seen := map[string]bool{}
	var out []Scenario
	for _, raw := range strings.Split(ids, ",") {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		s, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("unknown scenario %q", id)
		}
		if seen[id] {
			return nil, fmt.Errorf("scenario %q is listed twice", id)
		}
		seen[id] = true
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no scenarios listed")
	}
	return out, nil
}
