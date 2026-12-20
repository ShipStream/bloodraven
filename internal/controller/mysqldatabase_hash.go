package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// tenantInputsHashVersion labels the inputs of computeTenantInputsHash.
// It is separate from databaseRenderVersion, which says whether the
// rendered SQL changed; this says which inputs the fingerprint covers.
const tenantInputsHashVersion = "v1"

// computeTenantInputsHash fingerprints everything an apply depends on: the
// rendered-SQL version, the spec, the owner and users[] Secrets' revisions,
// the group's identity and its latest completed in-place restore.
//
// It does not cover the active site. Which primary the state was applied on
// is the receipt's job (status.verifiedEpoch, tenantAuthority): a matching
// hash with a stale receipt is verified against the new primary, read-only
// when nothing drifted, instead of re-applied.
//
// The Secrets contribute their UID and resourceVersion, never a digest of
// their bytes: status is caller-readable without Secret access, and a
// content digest would let a status reader offline-check password guesses.
// A revision changes exactly when the bytes do.
//
// The value is 32 hex digits, so it can never equal a 16-digit value of
// computeLegacyDatabaseHashV5.
func computeTenantInputsHash(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, users []tenantUserInput, fg *v1beta1.MysqlFailoverGroup) (string, error) {
	h := sha256.New()
	fmt.Fprintf(h, "inputs=%s\n", tenantInputsHashVersion)
	fmt.Fprintf(h, "render=%s\n", databaseRenderVersion)

	specJSON, err := json.Marshal(mdb.Spec)
	if err != nil {
		return "", fmt.Errorf("marshal spec: %w", err)
	}
	fmt.Fprintf(h, "spec=%s\n", specJSON)
	fmt.Fprintf(h, "secret=%s/%s\n", ownerSecret.UID, ownerSecret.ResourceVersion)
	// Spec order, which the list-map key keeps stable.
	for _, u := range users {
		fmt.Fprintf(h, "userSecret=%s=%s/%s\n", u.entry.SecretName, u.secret.UID, u.secret.ResourceVersion)
	}
	fmt.Fprintf(h, "group=%s\n", fg.UID)
	if fg.Status.RestoreInPlace != nil {
		fmt.Fprintf(h, "restore=%s\n", fg.Status.RestoreInPlace.ConfirmTokenUsed)
	}
	return hex.EncodeToString(h.Sum(nil))[:32], nil
}

// computeLegacyDatabaseHashV5 is the lastAppliedHash an operator before
// verified failover sweeps stamped (render version 5), with the active site
// it was stamped on passed explicitly. It exists only to recognise legacy
// Ready tenants at upgrade so they are verified, not re-applied.
//
// DO NOT EDIT THIS FUNCTION. Its output must stay byte-for-byte what
// release 7fda38a6's computeDatabaseHash produced; TestLegacyDatabaseHashV5Golden
// pins it against values captured from that function. The render version
// is the literal "5", not databaseRenderVersion, so bumping the constant
// does not change it. Recognition is removed in a later minor release;
// an upgrade that skips this release then re-applies every tenant once,
// which is safe.
func computeLegacyDatabaseHashV5(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, users []tenantUserInput, fg *v1beta1.MysqlFailoverGroup, site string) (string, error) {
	h := sha256.New()
	fmt.Fprintf(h, "render=%s\n", "5")

	specJSON, err := json.Marshal(mdb.Spec)
	if err != nil {
		return "", fmt.Errorf("marshal spec: %w", err)
	}
	fmt.Fprintf(h, "spec=%s\n", specJSON)
	fmt.Fprintf(h, "activeSite=%s\n", site)
	fmt.Fprintf(h, "secret=%s/%s\n", ownerSecret.UID, ownerSecret.ResourceVersion)
	for _, u := range users {
		fmt.Fprintf(h, "userSecret=%s=%s/%s\n", u.entry.SecretName, u.secret.UID, u.secret.ResourceVersion)
	}
	fmt.Fprintf(h, "group=%s\n", fg.UID)
	if fg.Status.RestoreInPlace != nil {
		fmt.Fprintf(h, "restore=%s\n", fg.Status.RestoreInPlace.ConfirmTokenUsed)
	}

	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// legacyHashMatch reports whether a tenant without a receipt carries a
// legacy lastAppliedHash for its current inputs, and on which site. The
// recorded site (status.activeSite) is tried first: it is the site of the
// last apply, and it also works when that site has since left spec.sites.
// Then every spec site. A match proves only that the inputs (spec, Secrets,
// group UID, restore token) are unchanged since that apply; the primary is
// then proven by real verification. Because the group is the current one, a
// restore completed while the operator was down changes the token and
// forces the full path.
func legacyHashMatch(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, users []tenantUserInput, fg *v1beta1.MysqlFailoverGroup) (site string, ok bool, err error) {
	st := &mdb.Status
	if st.VerifiedEpoch != "" || len(st.LastAppliedHash) != 16 {
		return "", false, nil
	}
	candidates := make([]string, 0, len(fg.Spec.Sites)+1)
	if st.ActiveSite != "" {
		candidates = append(candidates, st.ActiveSite)
	}
	for _, s := range fg.Spec.Sites {
		if s.Name != st.ActiveSite {
			candidates = append(candidates, s.Name)
		}
	}
	for _, candidate := range candidates {
		h, err := computeLegacyDatabaseHashV5(mdb, ownerSecret, users, fg, candidate)
		if err != nil {
			return "", false, err
		}
		if h == st.LastAppliedHash {
			return candidate, true, nil
		}
	}
	return "", false, nil
}
