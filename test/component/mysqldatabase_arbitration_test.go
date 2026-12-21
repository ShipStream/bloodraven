package component

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func (h *mdbHarness) reconcileNamed(name string) {
	h.t.Helper()
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: name},
	}); err != nil {
		h.t.Fatalf("Reconcile(%s) error = %v", name, err)
	}
}

func (h *mdbHarness) getNamed(name string) *v1beta1.MysqlDatabase {
	h.t.Helper()
	var out v1beta1.MysqlDatabase
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: name}, &out); err != nil {
		h.t.Fatalf("get mysqldatabase %s: %v", name, err)
	}
	return &out
}

func requirePhase(t *testing.T, mdb *v1beta1.MysqlDatabase, phase v1beta1.MysqlDatabasePhase, reason string) {
	t.Helper()
	if mdb.Status.Phase != phase {
		t.Fatalf("%s: phase = %q (message %q), want %s", mdb.Name, mdb.Status.Phase, mdb.Status.Message, phase)
	}
	if reason == "" {
		return
	}
	for _, c := range mdb.Status.Conditions {
		if c.Type == v1beta1.ConditionReady && c.Reason == reason {
			return
		}
	}
	t.Fatalf("%s: conditions %+v, want Ready reason %s", mdb.Name, mdb.Status.Conditions, reason)
}

func ownerSecretNamed(name, username, password string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: mdbNamespace},
		Data:       map[string][]byte{"username": []byte(username), "password": []byte(password)},
	}
}

// TestMysqlDatabaseBothRecordedUsersNameGoesToOlderOwner: two CRs that have
// both recorded one username — an older CR as its owner, a younger one in
// its users[] ledger — must not both stay Ready resetting each other's
// password. This state is what a simultaneous first claim inside the cache
// window leaves, or what an older operator's owner check let through. The
// younger CR is re-arbitrated even though it is Ready and its inputs hash
// the same, and it yields; in the other age order it keeps the name and the
// owner side yields instead.
func TestMysqlDatabaseBothRecordedUsersNameGoesToOlderOwner(t *testing.T) {
	for _, tc := range []struct {
		name          string
		siblingOlder  bool
		wantSelfReady bool
	}{
		{name: "the owner side is older", siblingOlder: true},
		{name: "the users[] side is older", siblingOlder: false, wantSelfReady: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created := metav1.NewTime(time.Now().Add(-time.Hour))
			self := mdbCR(withSupportUser, func(m *v1beta1.MysqlDatabase) { m.CreationTimestamp = created })
			h := newMdbHarness(t, self, mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret(), mdbSupportSecret(),
				ownerSecretNamed("sibling-owner", mdbSupportUser, "sibling-pw"))
			h.reconcile()
			h.requireReady()

			siblingCreated := metav1.NewTime(created.Add(time.Hour))
			if tc.siblingOlder {
				siblingCreated = metav1.NewTime(created.Add(-time.Hour))
			}
			sibling := mdbCR(func(m *v1beta1.MysqlDatabase) {
				m.Name = "tenant-sibling"
				m.CreationTimestamp = siblingCreated
				m.Spec.DatabaseName = "sibling_wms"
				m.Spec.Owner.SecretName = "sibling-owner"
			})
			if err := h.client.Create(context.Background(), sibling); err != nil {
				t.Fatalf("create sibling: %v", err)
			}
			sibling.Status.DatabaseCreated = true
			sibling.Status.OwnerUser = mdbSupportUser
			if err := h.client.Status().Update(context.Background(), sibling); err != nil {
				t.Fatalf("record the sibling's owner: %v", err)
			}

			// The sibling applied its own password last.
			h.server.addUser(mdbSupportUser, "sibling-pw")

			before := h.server.statementCount()
			h.reconcile()
			if !tc.wantSelfReady {
				requirePhase(t, h.get(), v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonUserClaimedBySibling)
				if stmts := h.server.statementsSince(before); len(stmts) != 0 {
					t.Fatalf("the CR that yields ran SQL: %v", stmts)
				}
				return
			}
			// The CR that keeps the name re-applies, although its inputs hash
			// the same, and restores its own password.
			h.requireReady()
			h.requirePasswordOf(mdbSupportUser, "%", mdbSupportPass)
			h.reconcileNamed("tenant-sibling")
			requirePhase(t, h.getNamed("tenant-sibling"), v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonOwnerConflict)
		})
	}
}

// TestMysqlDatabaseBothRecordedOwnerOlderReapplies: two CRs both recorded
// one owner name. The younger yields with OwnerConflict, but it may have set
// its password last; the older, Ready with an unchanged hash, must re-apply
// and restore its own instead of leaving its application locked out.
func TestMysqlDatabaseBothRecordedOwnerOlderReapplies(t *testing.T) {
	created := metav1.NewTime(time.Now().Add(-time.Hour))
	h := newMdbHarness(t, mdbCR(func(m *v1beta1.MysqlDatabase) { m.CreationTimestamp = created }),
		mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret(),
		ownerSecretNamed("sibling-owner", mdbOwnerUser, "sibling-pw"))
	h.reconcile()
	h.requireReady()

	sibling := mdbCR(func(m *v1beta1.MysqlDatabase) {
		m.Name = "tenant-sibling"
		m.CreationTimestamp = metav1.NewTime(created.Add(time.Minute))
		m.Spec.DatabaseName = "sibling_wms"
		m.Spec.Owner.SecretName = "sibling-owner"
	})
	if err := h.client.Create(context.Background(), sibling); err != nil {
		t.Fatalf("create sibling: %v", err)
	}
	sibling.Status.DatabaseCreated = true
	sibling.Status.OwnerUser = mdbOwnerUser
	if err := h.client.Status().Update(context.Background(), sibling); err != nil {
		t.Fatalf("record the sibling's owner: %v", err)
	}
	h.server.addUser(mdbOwnerUser, "sibling-pw")

	h.reconcile()
	h.requireReady()
	h.requirePasswordOf(mdbOwnerUser, "%", mdbOwnerPass)

	h.reconcileNamed("tenant-sibling")
	requirePhase(t, h.getNamed("tenant-sibling"), v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonOwnerConflict)
	h.requirePasswordOf(mdbOwnerUser, "%", mdbOwnerPass)
}

// TestMysqlDatabaseCrossedAbandonedOwnerRotations: two CRs each hold an
// abandoned owner rotation target, and each one's Secret now names the
// other's target. Each is refused the new name because the other recorded
// it, but refusing must not stop a CR from retiring its own abandoned
// target, or the two block each other on every retry. They converge: the
// first retires its target and fails, the second then takes that name, and
// the first takes the name the second released.
func TestMysqlDatabaseCrossedAbandonedOwnerRotations(t *testing.T) {
	older := metav1.NewTime(time.Now().Add(-2 * time.Hour))
	younger := metav1.NewTime(time.Now().Add(-time.Hour))
	a := mdbCR(func(m *v1beta1.MysqlDatabase) {
		m.CreationTimestamp = older
		m.Status.DatabaseCreated = true
		m.Status.OwnerUser = mdbOwnerUser
		m.Status.PendingOwnerUser = "acme_x"
	})
	b := mdbCR(func(m *v1beta1.MysqlDatabase) {
		m.Name = "tenant-sibling"
		m.CreationTimestamp = younger
		m.Spec.DatabaseName = "sibling_wms"
		m.Spec.Owner.SecretName = "sibling-owner"
		m.Status.DatabaseCreated = true
		m.Status.OwnerUser = "sibling_app"
		m.Status.PendingOwnerUser = "acme_y"
	})
	h := newMdbHarness(t, a, b, mdbGroup("dc1"), mdbOperatorSecret(),
		ownerSecretNamed(mdbOwnerSecretName, "acme_y", "a-pw"),
		ownerSecretNamed("sibling-owner", "acme_x", "b-pw"))
	h.server.addDatabase(mdbDatabase, "utf8mb4", "utf8mb4_unicode_ci")
	h.server.addDatabase("sibling_wms", "utf8mb4", "utf8mb4_unicode_ci")
	for _, u := range []string{mdbOwnerUser, "acme_x", "sibling_app", "acme_y"} {
		h.server.addUser(u, "old-pw")
	}

	h.reconcile()
	first := h.get()
	requirePhase(t, first, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonOwnerConflict)
	if first.Status.PendingOwnerUser != "" || h.server.hasUser("acme_x") {
		t.Fatalf("the refused CR kept its abandoned target (pending %q, account present %v)",
			first.Status.PendingOwnerUser, h.server.hasUser("acme_x"))
	}

	h.reconcileNamed("tenant-sibling")
	sibling := h.getNamed("tenant-sibling")
	requirePhase(t, sibling, v1beta1.MysqlDatabasePhaseReady, "")
	if sibling.Status.OwnerUser != "acme_x" || sibling.Status.PendingOwnerUser != "" {
		t.Fatalf("sibling records owner %q pending %q, want acme_x settled", sibling.Status.OwnerUser, sibling.Status.PendingOwnerUser)
	}

	h.reconcile()
	settled := h.requireReady()
	if settled.Status.OwnerUser != "acme_y" || settled.Status.PendingOwnerUser != "" {
		t.Fatalf("records owner %q pending %q, want acme_y settled", settled.Status.OwnerUser, settled.Status.PendingOwnerUser)
	}
	h.requirePasswordOf("acme_x", "%", "b-pw")
	h.requirePasswordOf("acme_y", "%", "a-pw")
}
