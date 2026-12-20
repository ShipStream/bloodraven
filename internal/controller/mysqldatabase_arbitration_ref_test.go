package controller

// Frozen reference copy of the List-based arbitration of 7fda38a6
// (internal/controller/mysqldatabase_reconciler.go at that commit). It is the
// oracle TestArbitrationIndexEquivalence compares the index-backed lookups
// against, so do not "fix" or refactor it: a change here silently moves the
// goalposts. The only transformations from the original are mechanical:
//
//   - r.List(namespace) becomes a list parameter (the caller passes the
//     namespace's CRs, in whatever order the cache returned them), and
//     r.ownerUsernameFromSecret becomes the secretUser parameter;
//   - the users[] claim guard, inline in Reconcile at 7fda38a6, is lifted
//     into refUsersClaimGuard with the same order of checks and messages;
//   - deleteScope's events are returned as strings instead of recorded.
//
// The status-reading helpers it calls (ownNameRecorded, recordedOwnerHosts,
// pendingOwnerHosts, ledgerUsernames, ledgerHostsForName, unionHosts,
// withoutHost) are not arbitration and are shared with production code.

import (
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func refMdbOutranks(a, b *v1beta1.MysqlDatabase) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

func refRecordedPrincipalClaim(st *v1beta1.MysqlDatabaseStatus, username string) (how string, pendingOnly, claimed bool) {
	if username == "" {
		return "", false, false
	}
	pendingOnly = true
	if st.OwnerUser == username || st.PendingOwnerUser == username {
		how, claimed = "owner", true
		pendingOnly = st.OwnerUser != username
	}
	for _, s := range st.AppliedUsers {
		if s.Username == username || s.PendingUsername == username {
			if !claimed {
				how, claimed = "status.appliedUsers", true
			}
			if s.Username == username {
				pendingOnly = false
			}
		}
	}
	if !claimed {
		return "", false, false
	}
	return how, pendingOnly, true
}

func refSiblingGrantsClaimIn(list *v1beta1.MysqlDatabaseList, selfName, groupName, username string) (string, bool) {
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == selfName || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != groupName {
			continue
		}
		for _, g := range other.Spec.Grants {
			if g.Username == username {
				return other.Name, true
			}
		}
	}
	return "", false
}

func refSiblingPrincipalClaimIn(list *v1beta1.MysqlDatabaseList, selfName, groupName, username string) (referrer, how string, claimed bool) {
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == selfName || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != groupName {
			continue
		}
		if how, _, ok := refRecordedPrincipalClaim(&other.Status, username); ok {
			return other.Name, how, true
		}
		for _, g := range other.Spec.Grants {
			if g.Username == username {
				return other.Name, "spec.grants[]", true
			}
		}
	}
	return "", "", false
}

func refSiblingRecordedClaimIn(list *v1beta1.MysqlDatabaseList, self *v1beta1.MysqlDatabase, username string) (referrer, how string, claimed bool) {
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == self.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != self.Spec.FailoverGroupRef.Name {
			continue
		}
		if h, _, ok := refRecordedPrincipalClaim(&other.Status, username); ok {
			return other.Name, h, true
		}
	}
	return "", "", false
}

func refOutrankingRecordedClaimIn(list *v1beta1.MysqlDatabaseList, self *v1beta1.MysqlDatabase, username string) (referrer, how string, claimed bool) {
	var best *v1beta1.MysqlDatabase
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == self.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != self.Spec.FailoverGroupRef.Name ||
			!refMdbOutranks(other, self) {
			continue
		}
		h, _, ok := refRecordedPrincipalClaim(&other.Status, username)
		if !ok || (best != nil && !refMdbOutranks(other, best)) {
			continue
		}
		best, how = other, h
	}
	if best == nil {
		return "", "", false
	}
	return best.Name, how, true
}

// refOwnershipConflict is ownershipConflict at 7fda38a6.
func refOwnershipConflict(list *v1beta1.MysqlDatabaseList, secretUser func(*v1beta1.MysqlDatabase) (string, error), mdb *v1beta1.MysqlDatabase, ownerUser string) (ownershipVerdict, error) {
	siblings := make([]*v1beta1.MysqlDatabase, 0, len(list.Items))
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == mdb.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != mdb.Spec.FailoverGroupRef.Name {
			continue
		}
		siblings = append(siblings, other)
	}
	slices.SortFunc(siblings, func(a, b *v1beta1.MysqlDatabase) int {
		if refMdbOutranks(a, b) {
			return -1
		}
		return 1
	})

	selfRecorded := ownNameRecorded(&mdb.Status, ownerUser)
	group := mdb.Spec.FailoverGroupRef.Name
	contested := false
	for _, other := range siblings {
		outranked := refMdbOutranks(other, mdb)
		if outranked && other.Spec.DatabaseName == mdb.Spec.DatabaseName {
			return ownershipVerdict{failReason: v1beta1.ReasonDatabaseNameConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already declares database %q on group %q; two CRs must not manage one database (deletionPolicy: Delete on either would drop the other's data)",
				other.Name, mdb.Spec.DatabaseName, group)}, nil
		}
		if outranked && !selfRecorded && other.Spec.Owner.SecretName == mdb.Spec.Owner.SecretName {
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already shares owner Secret %q on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, mdb.Spec.Owner.SecretName, group)}, nil
		}
		if how, pendingOnly, claimed := refRecordedPrincipalClaim(&other.Status, ownerUser); claimed && (!selfRecorded || outranked) {
			message := fmt.Sprintf(
				"MysqlDatabase %q already claims MySQL user %q (%s) on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, ownerUser, how, group)
			if pendingOnly {
				message += fmt.Sprintf("; the claim is %q's write-ahead record of a rotation in progress, and if that rotation is abandoned the record is released and this CR is re-checked", other.Name)
			}
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, siblingRecord: true, message: message}, nil
		} else if claimed {
			contested = true
		}
	}
	if selfRecorded {
		return ownershipVerdict{contested: contested}, nil
	}

	var pending ownershipVerdict
	for _, other := range siblings {
		if !refMdbOutranks(other, mdb) || other.Status.OwnerUser != "" {
			continue
		}
		peerUser, err := secretUser(other)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return ownershipVerdict{}, fmt.Errorf("read owner secret of MysqlDatabase %q: %w", other.Name, err)
			}
			if pending.pendingReason == "" {
				pending = ownershipVerdict{pendingReason: v1beta1.ReasonPeerOwnerSecretMissing, message: fmt.Sprintf(
					"higher-ranked MysqlDatabase %q's owner Secret %q cannot be read; deferring until the ownership check against it can be complete",
					other.Name, other.Spec.Owner.SecretName)}
			}
			continue
		}
		if peerUser == ownerUser {
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already owns MySQL user %q on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, ownerUser, group)}, nil
		}
	}
	return pending, nil
}

// refUsersClaimGuard is the users[] claim guard inline in Reconcile at
// 7fda38a6 (the block after the ownershipConflict switch). failMessage is
// the UserClaimedBySibling message; contested is the value the block leaves
// in its contested variable for a CR whose owner verdict was not contested.
func refUsersClaimGuard(list *v1beta1.MysqlDatabaseList, mdb *v1beta1.MysqlDatabase, users []tenantUserInput) (failMessage string, contested bool) {
	for _, u := range users {
		if ownNameRecorded(&mdb.Status, u.username) {
			if referrer, how, claimed := refOutrankingRecordedClaimIn(list, mdb, u.username); claimed {
				return fmt.Sprintf(
					"spec.users[] Secret %q names user %q, which the older MysqlDatabase %q has also recorded (%s); "+
						"a users[] principal belongs to exactly one MysqlDatabase and the older record wins — share a group-level principal through spec.grants[] instead",
					u.entry.SecretName, u.username, referrer, how), contested
			}
			if _, _, claimed := refSiblingRecordedClaimIn(list, mdb, u.username); claimed {
				contested = true
			}
			continue
		}
		if referrer, how, claimed := refSiblingPrincipalClaimIn(list, mdb.Name, mdb.Spec.FailoverGroupRef.Name, u.username); claimed {
			return fmt.Sprintf(
				"spec.users[] Secret %q names user %q, which MysqlDatabase %q already claims (%s); "+
					"a users[] principal belongs to exactly one MysqlDatabase — share a group-level principal through spec.grants[] instead",
				u.entry.SecretName, u.username, referrer, how), contested
		}
	}
	return "", contested
}

// refDeleteScope is deleteScope at 7fda38a6 with its events returned.
func refDeleteScope(list *v1beta1.MysqlDatabaseList, mdb *v1beta1.MysqlDatabase, reserved map[string]bool) (dropDB bool, dropOwners []managedPrincipal, events []string) {
	event := func(reason, format string, args ...any) {
		events = append(events, "Warning "+reason+" "+fmt.Sprintf(format, args...))
	}
	dropDB = true

	candidates := []managedPrincipal{}
	if mdb.Status.OwnerUser != "" {
		candidates = append(candidates, managedPrincipal{username: mdb.Status.OwnerUser, hosts: recordedOwnerHosts(&mdb.Status)})
	}
	if p := mdb.Status.PendingOwnerUser; p != "" {
		if p == mdb.Status.OwnerUser {
			candidates[0].hosts = unionHosts(candidates[0].hosts, pendingOwnerHosts(&mdb.Status))
		} else {
			candidates = append(candidates, managedPrincipal{username: p, hosts: pendingOwnerHosts(&mdb.Status)})
		}
	}

	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == mdb.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != mdb.Spec.FailoverGroupRef.Name {
			continue
		}
		if other.Spec.DatabaseName == mdb.Spec.DatabaseName {
			dropDB = false
		}
	}
	if !dropDB {
		event(v1beta1.EventDatabaseDropRefused,
			"another MysqlDatabase still declares database %q; not dropping it", mdb.Spec.DatabaseName)
	}

	ownGrants := make(map[string]bool, len(mdb.Spec.Grants))
	for _, g := range mdb.Spec.Grants {
		ownGrants[g.Username] = true
	}
	keepOwnGrantAccount := func(username string, hosts []string) ([]string, bool) {
		if !ownGrants[username] {
			return hosts, true
		}
		hosts = withoutHost(hosts, tenantUserHost)
		return hosts, len(hosts) > 0
	}

	for _, c := range candidates {
		candidate := c.username
		hosts, keep := keepOwnGrantAccount(candidate, c.hosts)
		if !keep {
			event(v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is declared in this MysqlDatabase's spec.grants[]; not dropping it", candidate)
			continue
		}
		c.hosts = hosts
		if reserved[candidate] {
			event(v1beta1.EventOwnerUserReservedSkipped,
				"owner user %q is a group-level principal of %q; not dropping it", candidate, mdb.Spec.FailoverGroupRef.Name)
			continue
		}
		if referrer, claimed := refSiblingGrantsClaimIn(list, mdb.Name, mdb.Spec.FailoverGroupRef.Name, candidate); claimed {
			event(v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is listed in MysqlDatabase %q's spec.grants[]; not dropping it", candidate, referrer)
			continue
		}
		if referrer, how, claimed := refSiblingPrincipalClaimIn(list, mdb.Name, mdb.Spec.FailoverGroupRef.Name, candidate); claimed {
			event(v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is still claimed by MysqlDatabase %q (%s); not dropping it", candidate, referrer, how)
			continue
		}
		dropOwners = append(dropOwners, c)
	}

	dropped := make(map[string]int, len(dropOwners))
	for i, c := range dropOwners {
		dropped[c.username] = i
	}
	for _, state := range mdb.Status.AppliedUsers {
		for _, name := range ledgerUsernames(state) {
			hosts, keep := keepOwnGrantAccount(name, ledgerHostsForName(state, name))
			if !keep {
				event(v1beta1.EventUserDropSkipped,
					"users[] principal %q is declared in this MysqlDatabase's spec.grants[]; not dropping it", name)
				continue
			}
			if i, ok := dropped[name]; ok {
				dropOwners[i].hosts = unionHosts(dropOwners[i].hosts, hosts)
				continue
			}
			if reserved[name] {
				event(v1beta1.EventUserReservedSkipped,
					"users[] principal %q is a group-level principal of %q; not dropping it", name, mdb.Spec.FailoverGroupRef.Name)
				continue
			}
			if referrer, how, claimed := refSiblingPrincipalClaimIn(list, mdb.Name, mdb.Spec.FailoverGroupRef.Name, name); claimed {
				event(v1beta1.EventUserDropSkipped,
					"users[] principal %q is still claimed by MysqlDatabase %q (%s); not dropping it", name, referrer, how)
				continue
			}
			dropped[name] = len(dropOwners)
			dropOwners = append(dropOwners, managedPrincipal{username: name, hosts: hosts})
		}
	}
	return dropDB, dropOwners, events
}
