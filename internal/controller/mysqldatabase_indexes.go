package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Arbitration indexes. Ownership arbitration needs, for one CR, the live
// siblings on its group that share its database name, its owner Secret, or a
// username; before these indexes it listed every MysqlDatabase in the
// namespace (deep-copied) once or twice per reconcile, which made a
// post-failover sweep of N tenants cost O(N^2) object copies.
//
// Each value is group + "/" + key (a group name is a DNS label and holds no
// "/"), and every lookup also passes client.InNamespace, so one exact-match
// field selector answers "on this group, in this namespace". One field per
// lookup on purpose: the cache reader serves a single exact-match
// requirement from the index and anything more by scanning.
//
// The lookups only gather candidates. The verdict code that runs over them
// is the List-based code it replaced, unchanged; TestArbitrationIndexEquivalence
// pins that the verdicts are identical to 7fda38a6's.
const (
	// mdbGroupDatabaseNameIndex: spec.databaseName.
	mdbGroupDatabaseNameIndex = ".mysqldatabase.group.databaseName"
	// mdbGroupOwnerSecretIndex: spec.owner.secretName.
	mdbGroupOwnerSecretIndex = ".mysqldatabase.group.ownerSecret"
	// mdbGroupRecordedUsernameIndex: every username the status records
	// (recordedUsernames: owner, pending owner, users[] ledger current and
	// pending names).
	mdbGroupRecordedUsernameIndex = ".mysqldatabase.group.recordedUsername"
	// mdbGroupGrantUsernameIndex: every spec.grants[].username.
	mdbGroupGrantUsernameIndex = ".mysqldatabase.group.grantUsername"
	// mdbGroupUnrecordedOwnerIndex: the group alone, for a CR that has not
	// recorded an owner (status.ownerUser empty). The intentions pass of
	// ownershipConflict judges exactly these by their owner Secret.
	mdbGroupUnrecordedOwnerIndex = ".mysqldatabase.group.unrecordedOwner"
	// mdbGroupArbitrationBlockedIndex: the group alone, for a CR whose Ready
	// condition is False for an arbitration reason. The peer handler wakes
	// all of them on every claim change, because any change may release
	// them.
	mdbGroupArbitrationBlockedIndex = ".mysqldatabase.group.arbitrationBlocked"
)

// mdbIndexKey is the value of a composite group index.
func mdbIndexKey(group, key string) string { return group + "/" + key }

// arbitrationBlockingReasons are the Ready=False reasons that mean "another
// CR's claim decides this one": the CR runs no SQL and waits for a peer to
// change. Peer events that may release such a CR are never deferred.
var arbitrationBlockingReasons = []string{
	v1beta1.ReasonDatabaseNameConflict,
	v1beta1.ReasonOwnerConflict,
	v1beta1.ReasonUserClaimedBySibling,
	v1beta1.ReasonPeerOwnerSecretMissing,
}

func isArbitrationReason(reason string) bool {
	return slices.Contains(arbitrationBlockingReasons, reason)
}

// mdbArbitrationBlocked reports whether a CR's Ready condition is False for
// an arbitration reason.
func mdbArbitrationBlocked(m *v1beta1.MysqlDatabase) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionReady)
	return c != nil && c.Status == "False" && isArbitrationReason(c.Reason)
}

func mdbGrantUsernames(m *v1beta1.MysqlDatabase) []string {
	out := make([]string, 0, len(m.Spec.Grants))
	for _, g := range m.Spec.Grants {
		out = append(out, g.Username)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func mdbGroupKeys(m *v1beta1.MysqlDatabase, keys []string) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, mdbIndexKey(m.Spec.FailoverGroupRef.Name, k))
	}
	return out
}

// mysqlDatabaseIndexes is every MysqlDatabase-reconciler index, in one table
// so SetupWithManager and the tests' fake clients cannot drift apart.
var mysqlDatabaseIndexes = []struct {
	obj     client.Object
	field   string
	extract client.IndexerFunc
}{
	{&v1beta1.MysqlFailoverGroup{}, mdbReservedSecretsIndex, mdbReservedSecrets},
	{&v1beta1.MysqlDatabase{}, mdbSecretNamesIndex, mdbSecretNames},
	{&v1beta1.MysqlDatabase{}, mdbFailoverGroupRefIndex, func(o client.Object) []string {
		return []string{o.(*v1beta1.MysqlDatabase).Spec.FailoverGroupRef.Name}
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupDatabaseNameIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		return mdbGroupKeys(m, []string{m.Spec.DatabaseName})
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupOwnerSecretIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		return mdbGroupKeys(m, []string{m.Spec.Owner.SecretName})
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupRecordedUsernameIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		return mdbGroupKeys(m, recordedUsernames(&m.Status))
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupGrantUsernameIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		return mdbGroupKeys(m, mdbGrantUsernames(m))
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupUnrecordedOwnerIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		if m.Status.OwnerUser != "" {
			return nil
		}
		return []string{m.Spec.FailoverGroupRef.Name}
	}},
	{&v1beta1.MysqlDatabase{}, mdbGroupArbitrationBlockedIndex, func(o client.Object) []string {
		m := o.(*v1beta1.MysqlDatabase)
		if !mdbArbitrationBlocked(m) {
			return nil
		}
		return []string{m.Spec.FailoverGroupRef.Name}
	}},
}

// RegisterMysqlDatabaseIndexes registers every cache index the MysqlDatabase
// reconciler reads through. SetupWithManager calls it; tests that drive the
// reconciler with a fake client register the same set through an adapter,
// because a lookup on an index the client does not have is an error, not an
// empty result.
func RegisterMysqlDatabaseIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	for _, ix := range mysqlDatabaseIndexes {
		if err := indexer.IndexField(ctx, ix.obj, ix.field, ix.extract); err != nil {
			return fmt.Errorf("index %s: %w", ix.field, err)
		}
	}
	return nil
}

// mdbIndexLookup is one exact-match lookup on a group index.
type mdbIndexLookup struct {
	index, value string
}

// lookupSiblings returns the live siblings of mdb on its group that match
// any of the lookups, each once, in rank order (mdbOutranks: older first,
// name as the tie-break). Self, CRs being deleted and other groups' CRs are
// dropped, as the List-based scans dropped them. Rank order makes every
// "first sibling that claims X" deterministic, where the scans reported
// whichever claimant the cache happened to list first.
func (r *MysqlDatabaseReconciler) lookupSiblings(ctx context.Context, mdb *v1beta1.MysqlDatabase, lookups ...mdbIndexLookup) ([]*v1beta1.MysqlDatabase, error) {
	seen := map[string]bool{}
	var out []*v1beta1.MysqlDatabase
	for _, l := range lookups {
		var list v1beta1.MysqlDatabaseList
		if err := r.List(ctx, &list, client.InNamespace(mdb.Namespace), client.MatchingFields{l.index: l.value}); err != nil {
			return nil, fmt.Errorf("list mysqldatabases by %s: %w", l.index, err)
		}
		for i := range list.Items {
			other := &list.Items[i]
			if seen[other.Name] || other.Name == mdb.Name || !other.DeletionTimestamp.IsZero() ||
				other.Spec.FailoverGroupRef.Name != mdb.Spec.FailoverGroupRef.Name {
				continue
			}
			seen[other.Name] = true
			out = append(out, other)
		}
	}
	sortByRank(out)
	return out, nil
}

// sortByRank orders CRs by mdbOutranks. Names are unique in a namespace, so
// the order is total.
func sortByRank(items []*v1beta1.MysqlDatabase) {
	slices.SortFunc(items, func(a, b *v1beta1.MysqlDatabase) int {
		if mdbOutranks(a, b) {
			return -1
		}
		return 1
	})
}

// recordedClaimLookup finds siblings that record username.
func recordedClaimLookup(group, username string) mdbIndexLookup {
	return mdbIndexLookup{mdbGroupRecordedUsernameIndex, mdbIndexKey(group, username)}
}

// grantClaimLookup finds siblings whose spec.grants[] names username.
func grantClaimLookup(group, username string) mdbIndexLookup {
	return mdbIndexLookup{mdbGroupGrantUsernameIndex, mdbIndexKey(group, username)}
}

// siblingPrincipalClaim is siblingPrincipalClaimIn over the siblings that
// record or grant-reference username: the union-of-claims check every
// apply-path drop shares.
func (r *MysqlDatabaseReconciler) siblingPrincipalClaim(ctx context.Context, mdb *v1beta1.MysqlDatabase, username string) (referrer, how string, claimed bool, err error) {
	group := mdb.Spec.FailoverGroupRef.Name
	siblings, err := r.lookupSiblings(ctx, mdb, recordedClaimLookup(group, username), grantClaimLookup(group, username))
	if err != nil {
		return "", "", false, err
	}
	referrer, how, claimed = siblingPrincipalClaimIn(siblings, mdb.Name, group, username)
	return referrer, how, claimed, nil
}

// usersClaimVerdict is the users[] claim guard's result: failMessage is a
// UserClaimedBySibling refusal; contested reports a name this CR keeps that
// a lower-ranked sibling has recorded too, so this CR must re-apply rather
// than trust its hash.
type usersClaimVerdict struct {
	failMessage string
	contested   bool
}

// usersClaimConflict is the users[] ownership arbitration: a username this CR
// has not yet recorded is refused when a live sibling on the group already
// claims it — as its owner, through its spec.grants[], or through its own
// ledger; a name both CRs have recorded goes to the older CR. See the call
// site in Reconcile for why it runs before the hash short-circuit.
//
// Per name, only the siblings that record it (and, for a name this CR has
// not recorded, the ones that grant-reference it) are read; the checks over
// them are the List-based ones they replaced.
func (r *MysqlDatabaseReconciler) usersClaimConflict(ctx context.Context, mdb *v1beta1.MysqlDatabase, users []tenantUserInput) (usersClaimVerdict, error) {
	group := mdb.Spec.FailoverGroupRef.Name
	var v usersClaimVerdict
	for _, u := range users {
		if ownNameRecorded(&mdb.Status, u.username) {
			siblings, err := r.lookupSiblings(ctx, mdb, recordedClaimLookup(group, u.username))
			if err != nil {
				return usersClaimVerdict{}, fmt.Errorf("users[] claim guard: %w", err)
			}
			if referrer, how, claimed := outrankingRecordedClaimIn(siblings, mdb, u.username); claimed {
				v.failMessage = fmt.Sprintf(
					"spec.users[] Secret %q names user %q, which the older MysqlDatabase %q has also recorded (%s); "+
						"a users[] principal belongs to exactly one MysqlDatabase and the older record wins — share a group-level principal through spec.grants[] instead",
					u.entry.SecretName, u.username, referrer, how)
				return v, nil
			}
			if _, _, claimed := siblingRecordedClaimIn(siblings, mdb, u.username); claimed {
				v.contested = true
			}
			continue
		}
		referrer, how, claimed, err := r.siblingPrincipalClaim(ctx, mdb, u.username)
		if err != nil {
			return usersClaimVerdict{}, fmt.Errorf("users[] claim guard: %w", err)
		}
		if claimed {
			v.failMessage = fmt.Sprintf(
				"spec.users[] Secret %q names user %q, which MysqlDatabase %q already claims (%s); "+
					"a users[] principal belongs to exactly one MysqlDatabase — share a group-level principal through spec.grants[] instead",
				u.entry.SecretName, u.username, referrer, how)
			return v, nil
		}
	}
	return v, nil
}
