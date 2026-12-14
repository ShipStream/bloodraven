package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// tenantAuthority is the primary incarnation a tenant's applied state is
// bound to: the group's active site as the operator last published it,
// identified by an epoch that changes with every promotion, reclone,
// restore and recreated group.
//
// The epoch is what status.verifiedEpoch records. A Ready tenant whose
// receipt names the current epoch is "current" and skips every MySQL
// statement, so epoch uniqueness is a correctness requirement, not a
// convenience: an authority change that kept the epoch would let a tenant
// skip verification on a primary it was never applied on. The inputs
// guarantee it:
//   - topologyGeneration is durable and moves with every active-site
//     change, so A->B->A gives three epochs even when B was never seen by
//     the tenant reconciler;
//   - the failover record's sequence (or time and target, for a record
//     written before records were numbered) moves with every promotion;
//   - the active site's server_uuid moves with every clone, so failing
//     back onto a recloned server is a new epoch;
//   - the in-place restore's consumed confirm token and the initFromBackup
//     restore's completion identity move with every restore that rewinds
//     the same primary;
//   - the group's UID moves when the group is recreated.
//
// Heartbeat fields (lastSeenTime, gtidExecuted, lag, conditions) are not
// inputs, so a busy group does not invalidate receipts.
type tenantAuthority struct {
	// epoch is 32 hex digits; empty when there is no active site.
	epoch string
	// site is status.activeSite.
	site string
	// serverUUID is status.sites[activeSite].serverUUID, the server the
	// snapshot and the full path must find behind the connection.
	serverUUID string
	// record is the effective failover record (zero without history).
	record FailoverRecord

	// settled reports whether a tenant may be verified or stamped against
	// this authority now; why says what is missing when it is not. A
	// planned-failover fence or a restore fence unsettles it.
	settled bool
	why     string
	// published reports settled ignoring the fences: the promotion is
	// published (active site set, read by the operator, writable, no newer
	// out-of-band record naming another target). The group predicate
	// compares it instead of settled so that entering a planned failover's
	// fence does not wake every tenant.
	published bool
	// restoreFence is the reason of a restore-type fence (RestoreInProgress,
	// RestoreDamagedPrimary), empty without one.
	restoreFence string
	// plannedFence reports the planned-failover fence.
	plannedFence bool
}

// tenantEpochDomain separates the epoch hash from every other hash the
// operator computes; bump the version only together with a migration that
// treats every receipt of the old version as stale.
const tenantEpochDomain = "tenant-epoch/v1\n"

// computeTenantAuthority derives the authority from fg as cached. now
// bounds the failover record copies exactly as EffectiveFailoverRecord does
// for the topology manager.
func computeTenantAuthority(fg *v1beta1.MysqlFailoverGroup, now time.Time) tenantAuthority {
	a := tenantAuthority{site: fg.Status.ActiveSite}
	// A record copy that cannot be read is ignored by
	// EffectiveFailoverRecord; the other copy still identifies the
	// promotion, and an unreadable pair leaves the zero record, whose
	// promotions topologyGeneration and serverUUID still distinguish.
	record, oobNewer, _ := EffectiveFailoverRecord(fg, now)
	a.record = record
	var site *v1beta1.SiteStatus
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == a.site {
			site = &fg.Status.Sites[i]
			break
		}
	}
	if site != nil {
		a.serverUUID = site.ServerUUID
	}
	if a.site != "" {
		a.epoch = tenantEpoch(fg, a)
	}

	switch {
	case a.site == "":
		a.why = "the group has no active site"
	case site == nil || a.serverUUID == "":
		a.why = fmt.Sprintf("the operator has not read the server identity of site %s yet", a.site)
	case site.State != v1beta1.SiteStateWritable:
		a.why = fmt.Sprintf("site %s is %s, not Writable", a.site, siteStateOrUnknown(site.State))
	case oobNewer && record.LastFailoverTarget != a.site:
		a.why = fmt.Sprintf("the promotion of site %s is not published in status yet", record.LastFailoverTarget)
	default:
		a.published = true
	}

	if reason, _, fenced := groupRestoreFenced(fg); fenced {
		a.restoreFence = reason
	}
	_, _, a.plannedFence = plannedFailoverFenced(fg)
	a.settled = a.published && a.restoreFence == "" && !a.plannedFence
	if a.published && !a.settled {
		if a.restoreFence != "" {
			a.why = "the group is fenced (" + a.restoreFence + ")"
		} else {
			a.why = "the group is fenced by a planned failover"
		}
	}
	return a
}

func siteStateOrUnknown(s v1beta1.SiteState) string {
	if s == "" {
		return "Unknown"
	}
	return string(s)
}

// tenantEpoch hashes the authority inputs. Each line is labelled, and the
// values are canonical: times in whole UTC seconds (the record's own
// comparison precision), integers in decimal.
func tenantEpoch(fg *v1beta1.MysqlFailoverGroup, a tenantAuthority) string {
	h := sha256.New()
	h.Write([]byte(tenantEpochDomain))
	fmt.Fprintf(h, "group=%s\n", fg.UID)
	fmt.Fprintf(h, "site=%s\n", a.site)
	fmt.Fprintf(h, "topologyGeneration=%d\n", fg.Status.TopologyGeneration)
	switch {
	case a.record.Sequence > 0:
		fmt.Fprintf(h, "record=seq:%d\n", a.record.Sequence)
	case !a.record.IsZero():
		fmt.Fprintf(h, "record=at:%d/%s\n", a.record.LastFailover.UTC().Truncate(time.Second).Unix(), a.record.LastFailoverTarget)
	default:
		h.Write([]byte("record=none\n"))
	}
	fmt.Fprintf(h, "serverUUID=%s\n", a.serverUUID)
	if rip := fg.Status.RestoreInPlace; rip != nil {
		fmt.Fprintf(h, "restoreInPlace=%s\n", rip.ConfirmTokenUsed)
	}
	if r := fg.Status.Restore; r != nil {
		completed := ""
		if r.CompletionTime != nil {
			completed = strconv.FormatInt(r.CompletionTime.UTC().Truncate(time.Second).Unix(), 10)
		}
		fmt.Fprintf(h, "restore=%s/%s/%s\n", r.Phase, r.JobUID, completed)
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// groupRestoreFenced reports the restore-type fences: an initFromBackup
// restore that has not succeeded, a primary a full-instance loader may have
// damaged, and an in-place restore in flight. They keep a MysqlDatabase
// Pending (no SQL, no verification) because the primary's dataset is being
// replaced under it.
func groupRestoreFenced(fg *v1beta1.MysqlFailoverGroup) (reason, message string, fenced bool) {
	if restoreInFlight(fg) {
		phase := "requested"
		if fg.Status.Restore != nil && fg.Status.Restore.Phase != "" {
			phase = string(fg.Status.Restore.Phase)
		}
		return v1beta1.ReasonRestoreInProgress,
			fmt.Sprintf("group %q has not finished its initFromBackup restore (phase %s)", fg.Name, phase), true
	}
	if damage := effectiveRestoreDamage(fg); damage != nil {
		return v1beta1.ReasonRestoreDamagedPrimary, restoreDamageMessage(damage), true
	}
	if inPlaceRestoreInFlight(fg) {
		phase := "requested" // spec set, status not yet observed
		if fg.Status.RestoreInPlace != nil {
			phase = string(fg.Status.RestoreInPlace.Phase)
		}
		return v1beta1.ReasonRestoreInProgress,
			fmt.Sprintf("group %q is mid in-place restore (phase %s)", fg.Name, phase), true
	}
	return "", "", false
}

// plannedFailoverFenced reports the planned-failover fence: the run holds
// the sites (Fencing through Promoting, or RollingBack). It only gates SQL:
// a tenant whose state is current or only needs verification stays Ready
// through it.
func plannedFailoverFenced(fg *v1beta1.MysqlFailoverGroup) (reason, message string, fenced bool) {
	if plannedFailoverOwnsSites(fg) {
		return v1beta1.ReasonPlannedFailoverInProgress,
			fmt.Sprintf("group %q is mid planned failover (phase %s)", fg.Name, fg.Status.PlannedFailover.Phase), true
	}
	return "", "", false
}

// groupPlannedWritePause reports a planned write pause: a window with no
// writable site that the operator made itself and ends itself (see
// write_pause.go). It is the planned-failover fence (the run holds the
// sites), or the group's Ready condition reporting PlannedWritePause,
// which also covers the maintenance handoff of an ordered update. During a
// pause the poll publishes status.activeSite "" (the fenced source is
// read-only), so the pause, not NoActiveSite, is what a tenant reports:
// like the planned fence it only gates SQL, and a Ready tenant has nothing
// to do in it.
func groupPlannedWritePause(fg *v1beta1.MysqlFailoverGroup) (reason, message string, paused bool) {
	if reason, message, fenced := plannedFailoverFenced(fg); fenced {
		return reason, message, true
	}
	if c := meta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionReady); c != nil && c.Reason == v1beta1.ReasonPlannedWritePause {
		what := c.Message
		if what == "" {
			what = "the operator paused writes"
		}
		return v1beta1.ReasonPlannedWritePause,
			fmt.Sprintf("group %q is in a planned write pause (%s)", fg.Name, what), true
	}
	return "", "", false
}

// tenantAuthorityChangedPredicate narrows the group watch to the
// transitions a MysqlDatabase acts on. It fires when:
//   - the epoch or the published state changes (both from
//     computeTenantAuthority, the same function the reconciler uses, so
//     the watch cannot miss a change the reconciler would see), except
//     while the new group is in a planned write pause;
//   - the group's reserved credential Secret names change;
//   - a restore-type fence is entered or left, or changes reason;
//   - the planned-failover fence is left;
//   - a planned write pause ends, whatever else that write changes (a
//     handoff can publish the promoted site inside the pause and clear the
//     pause in a later write that changes nothing else).
//
// It does not fire when the planned-failover fence is entered, nor for the
// epoch and published changes inside a planned write pause (the fenced
// source publishing no active site, the target published under the
// fence): a tenant has nothing to do then (current tenants stay Ready,
// others wait for the pause to end), and waking every tenant of a
// 5,000-tenant group for that would cost a reconcile each. The end of a
// pause always fires: a planned run's fence lifts, and a handoff ends with
// the promoted site published outside the pause, a new epoch. Every tenant
// that is waiting meanwhile has its own requeue. Heartbeat-only status
// writes change none of the inputs and do not fire. Annotation updates
// (the out-of-band failover record) are updates of the object, so they
// are seen.
func tenantAuthorityChangedPredicate(now func() time.Time) predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldFG, okOld := e.ObjectOld.(*v1beta1.MysqlFailoverGroup)
			newFG, okNew := e.ObjectNew.(*v1beta1.MysqlFailoverGroup)
			if !okOld || !okNew {
				return false
			}
			return tenantAuthorityChanged(oldFG, newFG, now())
		},
	}
}

// groupWatchPredicate is tenantAuthorityChangedPredicate plus the group's
// deletion, which still wakes the group's tenants (they report
// GroupNotYetCreated) and also drops what this process holds for the
// group: its sweep, snapshot and every tenant-sweep metric series.
func (r *MysqlDatabaseReconciler) groupWatchPredicate() predicate.Predicate {
	p := tenantAuthorityChangedPredicate(r.now)
	return predicate.Funcs{
		CreateFunc: p.Create,
		UpdateFunc: func(e event.UpdateEvent) bool {
			// The watch sees the group's writes in order: a pause that ends
			// here ends for the books too, so the next pause starts its own
			// first sight even if it is named like this one.
			oldFG, okOld := e.ObjectOld.(*v1beta1.MysqlFailoverGroup)
			newFG, okNew := e.ObjectNew.(*v1beta1.MysqlFailoverGroup)
			if okOld && okNew {
				_, _, was := groupPlannedWritePause(oldFG)
				_, _, is := groupPlannedWritePause(newFG)
				if was && !is {
					r.state().books.pauseEnded(newFG.UID, newAuthorityToken(newFG, ""))
				}
			}
			return p.Update(e)
		},
		GenericFunc: p.Generic,
		DeleteFunc: func(e event.DeleteEvent) bool {
			if fg, ok := e.Object.(*v1beta1.MysqlFailoverGroup); ok {
				r.state().forgetGroup(fg.Namespace, fg.Name, fg.UID)
			}
			return p.Delete(e)
		},
	}
}

func tenantAuthorityChanged(oldFG, newFG *v1beta1.MysqlFailoverGroup, now time.Time) bool {
	if !slices.Equal(reservedSecretNames(oldFG), reservedSecretNames(newFG)) {
		return true
	}
	_, _, wasPaused := groupPlannedWritePause(oldFG)
	_, _, paused := groupPlannedWritePause(newFG)
	if wasPaused && !paused {
		// Every exit from a pause fires, also one whose last write only
		// changes the group's Ready reason (the promoted site was already
		// published, inside the pause, by an earlier write that did not).
		return true
	}
	o, n := computeTenantAuthority(oldFG, now), computeTenantAuthority(newFG, now)
	if (o.epoch != n.epoch || o.published != n.published) && !paused {
		return true
	}
	if o.restoreFence != n.restoreFence {
		return true
	}
	return o.plannedFence && !n.plannedFence
}

// TenantEpochForTest is the group's current tenant epoch as the reconciler
// computes it, for component tests that check a receipt names it.
func TenantEpochForTest(fg *v1beta1.MysqlFailoverGroup, now time.Time) string {
	return computeTenantAuthority(fg, now).epoch
}
