package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"sort"
	"strings"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// status.topologyProblems (#366) attributes every cause behind the
// Degraded, RecoveryPending and Bootstrapping conditions to its site, or to
// the whole group. The conditions hold one reason each, last-writer-wins
// in the order updateCRStatusFor writes them, so a consumer that needs to
// know which site a problem belongs to, or whether a higher-ranked reason
// hides another problem, reads this list instead of re-deriving it from
// that order.
//
// The list is computed from the same snapshot as the conditions, in the
// same function, and stamped on the object in the same status write. Its
// digest covers the list and every status field it describes, so a write
// that changes those fields without writing the list (an operator from
// before it, after a rollback; the bootstrap-only condition write; a hand
// edit) leaves a digest that no longer matches: the attribution is then
// unknown, never stale.

// problemCauses collects topology problems without duplicates.
type problemCauses struct {
	items []v1beta1.TopologyProblem
	seen  map[v1beta1.TopologyProblem]bool
}

func (p *problemCauses) add(condition, reason, site string) {
	if reason == "" {
		return
	}
	item := v1beta1.TopologyProblem{Condition: condition, Reason: reason, Site: site}
	if p.seen == nil {
		p.seen = map[v1beta1.TopologyProblem]bool{}
	}
	if p.seen[item] {
		return
	}
	p.seen[item] = true
	p.items = append(p.items, item)
}

// topologyProblemCauses returns every cause the status write for snap
// reports, or hides, in the Degraded, RecoveryPending and Bootstrapping
// conditions. fg is the object the conditions are computed on (its
// restore-reclone queue and active site), refusals the group's refusal
// reasons. It mirrors the writers in updateCRStatusFor and
// setRefusalDegraded, without their ranking: each cause is listed whether
// or not it is the one the condition shows. The safety reasons
// applySafetyConditions writes are added when the list is stamped
// (stampTopologyProblems), from the object written.
func topologyProblemCauses(snap TopologySnapshot, fg *v1beta1.MysqlFailoverGroup, refusals []string) []v1beta1.TopologyProblem {
	var p problemCauses
	const degraded, recovery, bootstrapping = v1beta1.ConditionDegraded, v1beta1.ConditionRecoveryPending, v1beta1.ConditionBootstrapping

	// The topology verdict.
	switch verdict := topologyDegradedReason(snap); verdict {
	case v1beta1.ReasonHealthy:
	case v1beta1.ReasonSiteUnhealthy:
		if sites := unreachableBesideSolePrimary(snap); len(sites) > 0 {
			for _, s := range sites {
				p.add(degraded, verdict, s)
			}
		} else {
			// A fence a writable site that may not be primary needs, or
			// promotion candidates with no writable site: the group's.
			p.add(degraded, verdict, "")
		}
	default:
		// Initializing, PlannedWritePause, SplitBrain, NoPrimary,
		// TotalLoss, CrossSiteAlert and any verdict added later.
		p.add(degraded, verdict, "")
	}

	if bootstrapFailureStands(snap) {
		p.add(degraded, v1beta1.ReasonBootstrapFailed, snap.BootstrapTarget)
	}

	maxLag := fg.Spec.EffectiveMaxLagSeconds()
	for _, s := range snap.Sites {
		if s.Role == state.SiteRoleReadOnly || restoreReclonePending(fg, s.Name) {
			continue
		}
		if s.State == state.StateReadOnly && s.Name != fg.Status.ActiveSite && s.SourceConvergenceState != sourceConvergenceConverged {
			p.add(degraded, v1beta1.ReasonReplicationSourceMismatch, s.Name)
		}
		repl := s.Replication
		if repl == nil {
			continue
		}
		if !repl.IORunning || !repl.SQLRunning {
			p.add(degraded, v1beta1.ReasonReplicationBroken, s.Name)
		}
		if repl.SecondsBehindSource != nil && *repl.SecondsBehindSource > maxLag {
			p.add(degraded, v1beta1.ReasonReplicationLagging, s.Name)
		}
		if repl.LastError != "" {
			p.add(degraded, v1beta1.ReasonReplicationError, s.Name)
		}
	}

	if q := fg.Status.RestoreReclones; q != nil {
		for _, site := range q.Pending {
			p.add(degraded, v1beta1.ReasonRestoreReclonePending, site)
		}
	}

	for _, reason := range refusals {
		p.add(degraded, reason, "")
	}

	for _, s := range snap.Sites {
		if s.RecoveryState == v1beta1.RecoveryStateBlocked {
			p.add(degraded, v1beta1.ReasonDivergentTransactions, s.Name)
		}
		if s.LostGtid != "" || s.RecoveryState == v1beta1.RecoveryStateRecloneRequired {
			p.add(degraded, v1beta1.ReasonOwnTransactionsLost, s.Name)
		}
		switch s.RecoveryState {
		case v1beta1.RecoveryStateInProgress:
			p.add(recovery, v1beta1.ReasonRecoveryInProgress, s.Name)
		case v1beta1.RecoveryStateBlocked:
			p.add(recovery, v1beta1.ReasonDivergentTransactions, s.Name)
		case v1beta1.RecoveryStateRecloneRequired:
			p.add(recovery, v1beta1.ReasonOwnTransactionsLost, s.Name)
		}
	}
	// The headline the manager reports, in case it names a site the
	// per-site states above do not carry.
	switch snap.RecoveryState {
	case v1beta1.RecoveryStateInProgress:
		p.add(recovery, v1beta1.ReasonRecoveryInProgress, snap.RecoverySite)
	case v1beta1.RecoveryStateBlocked:
		p.add(recovery, v1beta1.ReasonDivergentTransactions, snap.RecoverySite)
	case v1beta1.RecoveryStateRecloneRequired:
		p.add(recovery, v1beta1.ReasonOwnTransactionsLost, snap.RecoverySite)
	}

	switch phase := BootstrapPhase(snap.BootstrapPhase); phase {
	case BootstrapPhaseCloning:
		p.add(bootstrapping, v1beta1.ReasonCloning, snap.BootstrapRecipient)
	case BootstrapPhaseRestarting:
		p.add(bootstrapping, v1beta1.ReasonWaitingForRestart, snap.BootstrapRecipient)
	case BootstrapPhaseSetupRepl:
		p.add(bootstrapping, v1beta1.ReasonSetupReplication, snap.BootstrapRecipient)
	case BootstrapPhaseFailed:
		if bootstrapFailureStands(snap) {
			p.add(bootstrapping, v1beta1.ReasonBootstrapFailed, snap.BootstrapTarget)
		}
	}
	return p.items
}

// unreachableBesideSolePrimary returns the unreachable core sites when the
// snapshot has exactly one writable core site, the active one, and no
// writable site that is not a primary candidate: the shape in which the
// verdict SiteUnhealthy means those sites are unreachable and nothing
// else. Otherwise nil.
func unreachableBesideSolePrimary(snap TopologySnapshot) []string {
	active := validSnapshotActiveSite(snap)
	if active == "" {
		return nil
	}
	var writable int
	var unreachable []string
	for _, s := range snap.Sites {
		if s.State == state.StateWritable && s.Role != state.SiteRolePrimaryCandidate {
			return nil
		}
		if s.Role == state.SiteRoleReadOnly {
			continue
		}
		switch s.State {
		case state.StateWritable:
			if s.Name != active {
				return nil
			}
			writable++
		case state.StateUnreachable:
			unreachable = append(unreachable, s.Name)
		}
	}
	if writable != 1 {
		return nil
	}
	return unreachable
}

// stampTopologyProblems writes status.topologyProblems on fg from causes,
// the safety reasons applySafetyConditions writes on fg, and the digest
// over the result and the fields it describes. Call it last, after every
// change to the status fields the digest covers.
func stampTopologyProblems(fg *v1beta1.MysqlFailoverGroup, causes []v1beta1.TopologyProblem, generation int64) {
	p := problemCauses{}
	for _, c := range causes {
		p.add(c.Condition, c.Reason, c.Site)
	}
	if reason := primaryObservationReason(fg); reason != "" {
		p.add(v1beta1.ConditionDegraded, reason, "")
	}
	if effectiveRestoreDamage(fg) != nil {
		p.add(v1beta1.ConditionDegraded, v1beta1.ReasonRestoreDamagedPrimary, "")
	}
	items := p.items
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.Condition != b.Condition {
			return a.Condition < b.Condition
		}
		if a.Site != b.Site {
			return a.Site < b.Site
		}
		return a.Reason < b.Reason
	})
	block := &v1beta1.TopologyProblemsStatus{
		Version:            v1beta1.TopologyProblemsVersion,
		ObservedGeneration: generation,
	}
	if len(items) > v1beta1.MaxTopologyProblems {
		items, block.Truncated = items[:v1beta1.MaxTopologyProblems], true
	}
	if len(items) > 0 {
		block.Items = items
	}
	fg.Status.TopologyProblems = block
	block.Digest = topologyProblemsDigest(&fg.Status)
}

// topologyProblemsDigestConditions are the conditions the digest covers:
// the three the list attributes, and Ready, which the deployment API's
// waiver reads beside them.
var topologyProblemsDigestConditions = []string{
	v1beta1.ConditionReady, v1beta1.ConditionDegraded, v1beta1.ConditionRecoveryPending, v1beta1.ConditionBootstrapping,
}

// topologyProblemsDigest is status.topologyProblems.digest for st: a
// SHA-256 over the block (without its digest) and the fields it
// describes, in a fixed JSON encoding. Times encode at second precision,
// as the API server stores them, so the digest of a stored object equals
// the one computed before the write.
func topologyProblemsDigest(st *v1beta1.MysqlFailoverGroupStatus) string {
	type condition struct {
		Type               string `json:"type"`
		Present            bool   `json:"present"`
		Status             string `json:"status,omitempty"`
		Reason             string `json:"reason,omitempty"`
		Message            string `json:"message,omitempty"`
		ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	}
	input := struct {
		Version            int32                           `json:"version"`
		ObservedGeneration int64                           `json:"observedGeneration"`
		Truncated          bool                            `json:"truncated"`
		Items              []v1beta1.TopologyProblem       `json:"items"`
		ActiveSite         string                          `json:"activeSite"`
		TopologyGeneration int64                           `json:"topologyGeneration"`
		Sites              []v1beta1.SiteStatus            `json:"sites"`
		BootstrapFailure   *v1beta1.BootstrapFailureStatus `json:"bootstrapFailure"`
		RestoreReclones    []string                        `json:"restoreReclones"`
		Conditions         []condition                     `json:"conditions"`
	}{
		ActiveSite:         st.ActiveSite,
		TopologyGeneration: st.TopologyGeneration,
		Sites:              st.Sites,
		BootstrapFailure:   st.BootstrapFailure,
	}
	// The queue decides which sites' replication causes are listed (a
	// queued site's are not) and RestoreReclonePending: a change to it
	// alone leaves an attribution that was computed without it.
	if q := st.RestoreReclones; q != nil {
		input.RestoreReclones = q.Pending
	}
	if b := st.TopologyProblems; b != nil {
		input.Version, input.ObservedGeneration, input.Truncated, input.Items = b.Version, b.ObservedGeneration, b.Truncated, b.Items
	}
	for _, t := range topologyProblemsDigestConditions {
		c := condition{Type: t}
		if found := apimeta.FindStatusCondition(st.Conditions, t); found != nil {
			c.Present, c.Status, c.Reason, c.Message, c.ObservedGeneration = true, string(found.Status), found.Reason, found.Message, found.ObservedGeneration
		}
		input.Conditions = append(input.Conditions, c)
	}
	raw, err := json.Marshal(input)
	if err != nil {
		// Every field is a plain value; this cannot fail. An empty digest
		// never matches a stored one.
		return ""
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// attributionUnknown names why fg's status.topologyProblems cannot be
// relied on, or returns "" when it can: it is present in the layout this
// operator writes, complete, written for exactly the generation fg has
// (an older one has not applied the spec; a newer one describes an
// object fg is not, such as a read from a cache that lags), stamped with
// the same generation as every condition it describes (the full status
// write stamps them together), and its digest matches the status it
// describes.
func attributionUnknown(fg *v1beta1.MysqlFailoverGroup) string {
	b := fg.Status.TopologyProblems
	switch {
	case b == nil:
		return "absent"
	case b.Version != v1beta1.TopologyProblemsVersion:
		return "unknown version"
	case b.Truncated:
		return "truncated"
	case b.ObservedGeneration < fg.Generation:
		return "older than the spec"
	case b.ObservedGeneration > fg.Generation:
		return "newer than the object"
	}
	for _, t := range topologyProblemsDigestConditions {
		if c := apimeta.FindStatusCondition(fg.Status.Conditions, t); c != nil && c.ObservedGeneration != b.ObservedGeneration {
			return "condition " + t + " from another generation"
		}
	}
	if b.Digest == "" || b.Digest != topologyProblemsDigest(&fg.Status) {
		return "digest mismatch"
	}
	return ""
}

// refusalReasons returns the distinct Degraded reasons of nn's group
// refusals, sorted.
func (r *TopologyManagerRunner) refusalReasons(nn types.NamespacedName) []string {
	r.refusalMu.Lock()
	defer r.refusalMu.Unlock()
	var out []string
	for _, ref := range r.refusals[nn] {
		if !slices.Contains(out, ref.reason) {
			out = append(out, ref.reason)
		}
	}
	slices.Sort(out)
	return out
}

// hasProblem reports whether items attribute condition with reason to
// some cause.
func hasProblem(items []v1beta1.TopologyProblem, condition, reason string) bool {
	return slices.ContainsFunc(items, func(p v1beta1.TopologyProblem) bool {
		return p.Condition == condition && p.Reason == reason
	})
}

// formatProblems renders items for logs and messages: condition/reason@site.
func formatProblems(items []v1beta1.TopologyProblem) string {
	parts := make([]string, len(items))
	for i, p := range items {
		site := p.Site
		if site == "" {
			site = "group"
		}
		parts[i] = p.Condition + "/" + p.Reason + "@" + site
	}
	return strings.Join(parts, ", ")
}

// StampTopologyProblemsForTest writes status.topologyProblems on fg as the
// runner's status write does, with items as the causes, at fg's
// generation, which that write also stamps on the conditions the block
// describes, for tests outside this package that build status by hand.
// Call it after the last change to the status it describes.
func StampTopologyProblemsForTest(fg *v1beta1.MysqlFailoverGroup, items ...v1beta1.TopologyProblem) {
	for i := range fg.Status.Conditions {
		if slices.Contains(topologyProblemsDigestConditions, fg.Status.Conditions[i].Type) {
			fg.Status.Conditions[i].ObservedGeneration = fg.Generation
		}
	}
	stampTopologyProblems(fg, items, fg.Generation)
}
