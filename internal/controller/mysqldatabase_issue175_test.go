package controller

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Pins for issue #175 item 1 ("owner conflict checks ignore siblings'
// pending claims"). The original diagnosis was fixed by 06c399e6
// (recordedPrincipalClaim in ownershipConflict, pending names in
// tenantClaimedUsernames); these pin each surface separately so a later
// refactor of arbitration cannot drop one quietly.

// issue175Sibling is an older sibling on the same group with its own
// database and owner Secret.
func issue175Sibling(mutate func(*v1beta1.MysqlDatabase)) *v1beta1.MysqlDatabase {
	return mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.Name = "tenant-sibling"
		m.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
		m.Spec.DatabaseName = "sibling_wms"
		m.Spec.Owner.SecretName = "sibling-owner"
		m.Status.OwnerUser = "sibling_app"
		mutate(m)
	})
}

// issue175Reconcile reconciles tenant-acme (owner acme_app, created an hour
// ago) next to sibling and returns its Ready condition. A CR that gets past
// arbitration hits a refused dial and parks PrimaryUnavailable.
func issue175Reconcile(t *testing.T, sibling *v1beta1.MysqlDatabase) *metav1.Condition {
	t.Helper()
	self := mdbTestCR(func(m *v1beta1.MysqlDatabase) { m.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour)) })
	siblingSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sibling-owner", Namespace: mdbTestNamespace},
		Data:       map[string][]byte{"username": []byte("sibling_app"), "password": []byte("pw")},
	}
	r, c, _ := newMdbReconciler(t, self, sibling, siblingSecret, mdbTestGroup(), mdbTestOwnerSecret(), mdbTestOperatorSecret())
	r.OpenDB = func(user, password, addr, tlsConfigName string) (*sql.DB, error) { return nil, errTestDialRefused }
	if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	return readyCondition(getMdb(t, c))
}

// TestOwnerConflictPendingOwnerClaim: a sibling's owner rotation target
// (status.pendingOwnerUser) claims the name before its account exists.
func TestOwnerConflictPendingOwnerClaim(t *testing.T) {
	cond := issue175Reconcile(t, issue175Sibling(func(m *v1beta1.MysqlDatabase) {
		m.Status.PendingOwnerUser = "acme_app"
	}))
	if cond == nil || cond.Reason != v1beta1.ReasonOwnerConflict || !strings.Contains(cond.Message, "rotation in progress") {
		t.Fatalf("Ready = %+v, want OwnerConflict naming the sibling's rotation in progress", cond)
	}
}

// TestOwnerConflictPendingUsersLedgerClaim: a sibling's users[] ledger
// rotation target (appliedUsers[].pendingUsername) claims the name too.
func TestOwnerConflictPendingUsersLedgerClaim(t *testing.T) {
	cond := issue175Reconcile(t, issue175Sibling(func(m *v1beta1.MysqlDatabase) {
		m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("sibling-support", "sibling_support", "acme_app")}
	}))
	if cond == nil || cond.Reason != v1beta1.ReasonOwnerConflict || !strings.Contains(cond.Message, "status.appliedUsers") {
		t.Fatalf("Ready = %+v, want OwnerConflict naming the sibling's ledger", cond)
	}
}

// TestSiblingGrantsNamingOwnerIsNotAConflict: a sibling's spec.grants[]
// naming this CR's owner is a documented cross-tenant grant
// (7.tenant-databases.md), not an ownership claim: the CR proceeds.
func TestSiblingGrantsNamingOwnerIsNotAConflict(t *testing.T) {
	cond := issue175Reconcile(t, issue175Sibling(func(m *v1beta1.MysqlDatabase) {
		m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "acme_app", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
	}))
	if cond == nil || cond.Reason != v1beta1.ReasonPrimaryUnavailable {
		t.Fatalf("Ready = %+v, want arbitration passed (PrimaryUnavailable from the refused dial)", cond)
	}
}

// TestGroupCredentialRefusesPendingUsersClaimAndDeletingTenant: the group
// credential path (tenantClaimedUsernames) refuses a role whose username a
// tenant has written ahead as a users[] rotation target, and keeps refusing
// while the claiming tenant is being deleted (only its finalizer decides
// whether the account survives).
func TestGroupCredentialRefusesPendingUsersClaimAndDeletingTenant(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(m *v1beta1.MysqlDatabase)
	}{
		{"pending users[] ledger name", func(m *v1beta1.MysqlDatabase) {
			m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("support", "tenant_support", "tenant_app")}
		}},
		{"current users[] ledger name", func(m *v1beta1.MysqlDatabase) {
			m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("support", "tenant_app", "")}
		}},
		{"deleting tenant's recorded owner", func(m *v1beta1.MysqlDatabase) {
			now := metav1.Now()
			m.DeletionTimestamp = &now
			m.Finalizers = []string{v1beta1.MysqlDatabaseFinalizer}
			m.Status.OwnerUser = "tenant_app"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := &v1beta1.MysqlFailoverGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "main", Namespace: mdbTestNamespace},
				Spec: v1beta1.MysqlFailoverGroupSpec{
					Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-operator", AppSecretName: "mysql-app"},
					Sites:       []v1beta1.SiteSpec{{Name: "dc1", ServerID: 101, Role: v1beta1.SiteRolePrimaryCandidate}},
				},
			}
			fg.Status.ActiveSite = "dc1"
			mdb := mdbTestCR(tc.mutate)
			// The claim check lists the group's tenants through the
			// spec.failoverGroupRef.name index, which the production
			// manager cache always carries (RegisterMysqlDatabaseIndexes).
			c := withMysqlDatabaseIndexes(fake.NewClientBuilder().
				WithScheme(testScheme()).
				WithStatusSubresource(&v1beta1.MysqlDatabase{}).
				WithObjects(fg, mdb,
					&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mysql-operator", Namespace: mdbTestNamespace},
						Data: map[string][]byte{"username": []byte("operator"), "password": []byte("op-pw")}},
					&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mysql-app", Namespace: mdbTestNamespace},
						Data: map[string][]byte{"username": []byte("tenant_app"), "password": []byte("app-pw")}})).
				Build()
			r := &MysqlFailoverGroupReconciler{Client: c, Scheme: testScheme()}
			err := r.reconcileCredentials(context.Background(), fg)
			if err == nil || !strings.Contains(err.Error(), "tenant_app") || !strings.Contains(err.Error(), "tenant-acme") {
				t.Fatalf("reconcileCredentials() = %v, want a refusal naming tenant_app and tenant-acme", err)
			}
		})
	}
}
