//go:build envtest

package envtest

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
)

// These tests exercise the MysqlDatabase CRD against a real API server: the
// structural schema (patterns, enums), the CEL rules, the defaults, the
// status subresource, and the finalizer lifecycle. Nothing here reaches
// MySQL — the reconciler's dialer fails the test if it is called, because
// every case below must reach its verdict without a connection.

func newMysqlDatabaseCR(namespace, name string) *v1beta1.MysqlDatabase {
	return &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
			DatabaseName:     "acme_wms",
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: "acme-mysql-owner"},
		},
	}
}

func newMysqlDatabaseReconciler(t *testing.T) *controller.MysqlDatabaseReconciler {
	t.Helper()
	return &controller.MysqlDatabaseReconciler{
		// Arbitration reads through cache indexes; the API server serves
		// no custom field selectors, so the direct client filters them.
		Client:   newDirectIndexClient(t),
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(50),
		OpenDB: func(user, password, addr, tlsConfigName string) (*sql.DB, error) {
			t.Fatalf("reconciler dialed MySQL (user=%q addr=%q) when it should not have", user, addr)
			return nil, nil
		},
	}
}

// deleteAndDrainFinalizer deletes the CR and runs one reconcile so the
// deletion path releases the finalizer. Without the drain, any test whose
// reconciler added the finalizer would leave the object stuck with a
// deletionTimestamp and its namespace forever terminating.
func deleteAndDrainFinalizer(t *testing.T, r *controller.MysqlDatabaseReconciler, nn types.NamespacedName) {
	t.Helper()
	var cr v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &cr); err != nil {
		return
	}
	_ = k8sClient.Delete(ctx, &cr)
	_, _ = r.Reconcile(ctx, ctrl.Request{NamespacedName: nn})
}

func mysqlDatabaseReadyCondition(mdb *v1beta1.MysqlDatabase) *metav1.Condition {
	for i := range mdb.Status.Conditions {
		if mdb.Status.Conditions[i].Type == "Ready" {
			return &mdb.Status.Conditions[i]
		}
	}
	return nil
}

func TestMysqlDatabase_EnvtestDefaults(t *testing.T) {
	ns := createNamespace(t, "mydb-defaults")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")

	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })

	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "tenant-acme"}, &got); err != nil {
		t.Fatalf("get MysqlDatabase: %v", err)
	}

	if got.Spec.CharacterSet != "utf8mb4" {
		t.Errorf("spec.characterSet = %q, want utf8mb4", got.Spec.CharacterSet)
	}
	// No persisted collation default (A-53): unset means the character
	// set's default collation, resolved by MySQL.
	if got.Spec.Collation != "" {
		t.Errorf("spec.collation = %q, want unset", got.Spec.Collation)
	}
	// The default that matters. Dropping a tenant database because a CR was
	// garbage-collected is an unrecoverable data-loss incident, so the API
	// server must default this to Retain without the caller saying so.
	if got.Spec.DeletionPolicy != v1beta1.DeletionPolicyRetain {
		t.Errorf("spec.deletionPolicy = %q, want Retain", got.Spec.DeletionPolicy)
	}
	if len(got.Spec.Owner.Privileges) != 1 || got.Spec.Owner.Privileges[0] != v1beta1.PrivilegeAllPrivileges {
		t.Errorf("spec.owner.privileges = %v, want [ALL PRIVILEGES]", got.Spec.Owner.Privileges)
	}
}

func TestMysqlDatabase_EnvtestSchemaRejections(t *testing.T) {
	ns := createNamespace(t, "mydb-reject")

	cases := []struct {
		name   string
		mutate func(*v1beta1.MysqlDatabase)
	}{
		{
			name:   "database name with a backtick",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "acme`wms" },
		},
		{
			name:   "database name with a quote and trailing SQL",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "acme'; DROP DATABASE other; --" },
		},
		{
			name:   "database name with a hyphen",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "acme-wms" },
		},
		{
			name:   "empty database name",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "" },
		},
		{
			name:   "database name over 64 characters",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = strings.Repeat("a", 65) },
		},
		{
			name:   "character set with injected DDL",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.CharacterSet = "utf8mb4 DEFAULT ENCRYPTION='N'" },
		},
		{
			name:   "collation with injected DDL",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "x; DROP DATABASE other" },
		},
		{
			name:   "owner privilege outside the allowlist",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.Owner.Privileges = []v1beta1.MysqlPrivilege{"SUPER"} },
		},
		{
			// The privilege that must never be expressible through this CRD.
			name:   "owner GRANT OPTION",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.Owner.Privileges = []v1beta1.MysqlPrivilege{"GRANT OPTION"} },
		},
		{
			name: "owner ALL PRIVILEGES combined with another privilege",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Owner.Privileges = []v1beta1.MysqlPrivilege{
					v1beta1.PrivilegeAllPrivileges, v1beta1.PrivilegeSelect,
				}
			},
		},
		{
			name: "grant privilege outside the allowlist",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{
					{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{"FILE"}},
				}
			},
		},
		{
			name: "grant username with a quote",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{
					{Username: "maester'@'%", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
				}
			},
		},
		{
			name: "grant with no privileges",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "maester"}}
			},
		},
		{
			name: "duplicate grant usernames",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{
					{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
					{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeDelete}},
				}
			},
		},
		{
			name:   "unknown deletion policy",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DeletionPolicy = "Destroy" },
		},
		{
			// users[] must never express an all-privileges principal; that
			// shape is the owner's.
			name: "users ALL PRIVILEGES",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{
					{SecretName: "support-ro-mysql", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeAllPrivileges}},
				}
			},
		},
		{
			name: "users GRANT OPTION",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{
					{SecretName: "support-ro-mysql", Privileges: []v1beta1.MysqlPrivilege{"GRANT OPTION"}},
				}
			},
		},
		{
			name: "users entry with no privileges",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: "support-ro-mysql"}}
			},
		},
		{
			name: "users entry reusing the owner secret",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{
					{SecretName: m.Spec.Owner.SecretName, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
				}
			},
		},
		{
			name: "duplicate users secret names",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{
					{SecretName: "support-ro-mysql", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
					{SecretName: "support-ro-mysql", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeDelete}},
				}
			},
		},
		{
			name: "negative users resource limit",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{
					{
						SecretName:     "support-ro-mysql",
						Privileges:     []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect},
						ResourceLimits: &v1beta1.MysqlUserResourceLimits{MaxUserConnections: -1},
					},
				}
			},
		},
		{
			// The items pattern admits only IP/CIDR/wildcard characters;
			// hostnames never reach the Go-side validator.
			name: "owner host that is a hostname",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Owner.Hosts = []string{"db.example.com"}
			},
		},
		{
			name: "duplicate owner hosts",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Owner.Hosts = []string{"10.0.0.1", "10.0.0.1"}
			},
		},
		{
			name: "more than eight users hosts",
			mutate: func(m *v1beta1.MysqlDatabase) {
				m.Spec.Users = []v1beta1.MysqlDatabaseUser{{
					SecretName: "support-ro-mysql",
					Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect},
					Hosts:      []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5", "10.0.0.6", "10.0.0.7", "10.0.0.8", "10.0.0.9"},
				}}
			},
		},
		{
			name:   "empty owner secret name",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.Owner.SecretName = "" },
		},
		{
			name:   "empty group ref",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.FailoverGroupRef.Name = "" },
		},
		{
			name:   "system schema mysql",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "mysql" },
		},
		{
			// Case-insensitive: the denylist must not be bypassable by casing.
			name:   "system schema SYS in uppercase",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "SYS" },
		},
		{
			name:   "system schema information_schema",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "information_schema" },
		},
		{
			name:   "system schema performance_schema",
			mutate: func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "performance_schema" },
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cr := newMysqlDatabaseCR(ns, fmt.Sprintf("reject-%d", i))
			tc.mutate(cr)
			if err := k8sClient.Create(ctx, cr); err == nil {
				_ = k8sClient.Delete(ctx, cr)
				t.Fatal("API server accepted the CR; it must be rejected by the schema")
			}
		})
	}
}

// TestMysqlDatabase_EnvtestDatabaseNameIsImmutable pins the XValidation
// transition rule: MySQL has no schema rename, so an edited databaseName
// would CREATE a second database and orphan the first — the API server must
// refuse the edit outright.
func TestMysqlDatabase_EnvtestDatabaseNameIsImmutable(t *testing.T) {
	ns := createNamespace(t, "mydb-immutable")

	cr := newMysqlDatabaseCR(ns, "tenant-immutable")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })

	cr.Spec.DatabaseName = "renamed_wms"
	if err := k8sClient.Update(ctx, cr); err == nil {
		t.Fatal("API server accepted a databaseName change; the field must be immutable")
	}

	// Any other spec edit still goes through.
	var fresh v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cr), &fresh); err != nil {
		t.Fatalf("get: %v", err)
	}
	fresh.Spec.Grants = []v1beta1.MysqlDatabaseGrant{
		{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
	}
	if err := k8sClient.Update(ctx, &fresh); err != nil {
		t.Fatalf("an unrelated spec edit was rejected: %v", err)
	}
}

// TestMysqlDatabase_EnvtestExplicitEmptyOwnerPrivilegesRejected covers the
// case the typed client cannot express: an explicit empty privileges list.
// The Go struct serializes it away via omitempty, so the raw object is
// created unstructured — exactly what kubectl apply with `privileges: []`
// would send. Absent is the only way to ask for the ALL PRIVILEGES
// default; an explicit [] must be rejected like grants[].privileges.
func TestMysqlDatabase_EnvtestExplicitEmptyOwnerPrivilegesRejected(t *testing.T) {
	ns := createNamespace(t, "mydb-empty-privs")

	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "shipstream.io/v1beta1",
		"kind":       "MysqlDatabase",
		"metadata":   map[string]any{"name": "tenant-empty", "namespace": ns},
		"spec": map[string]any{
			"failoverGroupRef": map[string]any{"name": "main"},
			"databaseName":     "acme_wms",
			"owner": map[string]any{
				"secretName": "acme-mysql-owner",
				"privileges": []any{},
			},
		},
	}}

	if err := k8sClient.Create(ctx, u); err == nil {
		_ = k8sClient.Delete(ctx, u)
		t.Fatal("API server accepted an explicit empty owner.privileges; MinItems=1 must reject it")
	}
}

// TestMysqlDatabase_EnvtestFailoverGroupRefIsImmutable pins the failoverGroupRef transition
// rule: the reconciler cannot move a schema between groups, so retargeting
// would orphan the database on the old group and aim any later cleanup at
// the wrong MySQL. The API server must refuse the edit outright.
func TestMysqlDatabase_EnvtestFailoverGroupRefIsImmutable(t *testing.T) {
	ns := createNamespace(t, "mydb-group-immutable")

	cr := newMysqlDatabaseCR(ns, "tenant-group")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })

	cr.Spec.FailoverGroupRef.Name = "other-group"
	err := k8sClient.Update(ctx, cr)
	if err == nil {
		t.Fatal("API server accepted a failoverGroupRef change; the field must be immutable")
	}
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec.failoverGroupRef is immutable") {
		t.Fatalf("failoverGroupRef change: want the immutability rule's message, got %v", err)
	}
}

func TestMysqlDatabase_EnvtestAcceptsFullAllowlist(t *testing.T) {
	ns := createNamespace(t, "mydb-allowlist")

	privs := make([]v1beta1.MysqlPrivilege, 0)
	for _, name := range v1beta1.AllowedPrivilegeNames() {
		if name == string(v1beta1.PrivilegeAllPrivileges) {
			continue // cannot be combined; covered separately
		}
		privs = append(privs, v1beta1.MysqlPrivilege(name))
	}

	cr := newMysqlDatabaseCR(ns, "tenant-allowlist")
	cr.Spec.Owner.Privileges = privs
	cr.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: "app-mysql", Privileges: privs}}
	cr.Spec.Grants = []v1beta1.MysqlDatabaseGrant{
		{Username: "maester", Privileges: privs},
		{Username: "reporting", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeAllPrivileges}},
	}

	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("API server rejected a CR using the full allowlist: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })
}

// TestMysqlDatabase_EnvtestPendingWithoutGroup is the ordering case: a
// MysqlDatabase applied before its MysqlFailoverGroup must go Pending with a
// Ready=False condition, not Failed and not an error.
func TestMysqlDatabase_EnvtestPendingWithoutGroup(t *testing.T) {
	ns := createNamespace(t, "mydb-pending")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}

	r := newMysqlDatabaseReconciler(t)
	nn := types.NamespacedName{Namespace: ns, Name: "tenant-acme"}
	t.Cleanup(func() { deleteAndDrainFinalizer(t, r, nn) })

	// First reconcile adds the finalizer and requeues.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile (finalizer): %v", err)
	}
	var afterFinalizer v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &afterFinalizer); err != nil {
		t.Fatalf("get after finalizer reconcile: %v", err)
	}
	if !controllerutil.ContainsFinalizer(&afterFinalizer, v1beta1.MysqlDatabaseFinalizer) {
		t.Fatal("finalizer was not added")
	}

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Error("want a non-zero requeue while the group is absent")
	}

	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatalf("get after reconcile: %v", err)
	}
	if got.Status.Phase != v1beta1.MysqlDatabasePhasePending {
		t.Errorf("status.phase = %q, want Pending", got.Status.Phase)
	}
	if got.Status.ObservedGeneration != got.Generation {
		t.Errorf("status.observedGeneration = %d, want %d", got.Status.ObservedGeneration, got.Generation)
	}
	cond := mysqlDatabaseReadyCondition(&got)
	if cond == nil {
		t.Fatal("Ready condition missing; it is part of the polling contract")
	}
	if cond.Status != metav1.ConditionFalse || cond.Reason != v1beta1.ReasonGroupNotYetCreated {
		t.Errorf("Ready = %s/%s, want False/GroupNotYetCreated", cond.Status, cond.Reason)
	}
	if cond.ObservedGeneration != got.Generation {
		t.Errorf("Ready condition observedGeneration = %d, want %d", cond.ObservedGeneration, got.Generation)
	}
}

// TestMysqlDatabase_EnvtestStatusIsASubresource proves a caller cannot forge
// status through the main resource endpoint — the reason a caller Role that
// grants update on mysqldatabases still cannot claim "Ready".
func TestMysqlDatabase_EnvtestStatusIsASubresource(t *testing.T) {
	ns := createNamespace(t, "mydb-status")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })

	nn := types.NamespacedName{Namespace: ns, Name: "tenant-acme"}
	var forged v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &forged); err != nil {
		t.Fatalf("get: %v", err)
	}
	forged.Status.Phase = v1beta1.MysqlDatabasePhaseReady
	forged.Status.OwnerUser = "impostor"
	if err := k8sClient.Update(ctx, &forged); err != nil {
		t.Fatalf("update spec-side: %v", err)
	}

	var after v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &after); err != nil {
		t.Fatalf("get after update: %v", err)
	}
	if after.Status.Phase == v1beta1.MysqlDatabasePhaseReady || after.Status.OwnerUser == "impostor" {
		t.Fatalf("status was writable through the main resource: %+v", after.Status)
	}

	// The status subresource does accept it.
	after.Status.Phase = v1beta1.MysqlDatabasePhaseReady
	after.Status.OwnerUser = "acme_app"
	if err := k8sClient.Status().Update(ctx, &after); err != nil {
		t.Fatalf("status subresource update: %v", err)
	}
	var final v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &final); err != nil {
		t.Fatalf("get after status update: %v", err)
	}
	if final.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
		t.Fatalf("status.phase = %q after a subresource write, want Ready", final.Status.Phase)
	}
}

// TestMysqlDatabase_EnvtestRetainDeletionReleasesFinalizer covers the default
// deletion policy end to end against a real API server: the CR goes away and
// MySQL is never contacted (the dialer would fail the test).
func TestMysqlDatabase_EnvtestRetainDeletionReleasesFinalizer(t *testing.T) {
	ns := createNamespace(t, "mydb-retain")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}

	r := newMysqlDatabaseReconciler(t)
	nn := types.NamespacedName{Namespace: ns, Name: "tenant-acme"}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile (finalizer): %v", err)
	}

	var live v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &live); err != nil {
		t.Fatalf("get: %v", err)
	}
	if err := k8sClient.Delete(ctx, &live); err != nil {
		t.Fatalf("delete: %v", err)
	}

	// The finalizer holds the object; the API server has stamped
	// deletionTimestamp.
	var deleting v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &deleting); err != nil {
		t.Fatalf("get during deletion: %v", err)
	}
	if deleting.DeletionTimestamp.IsZero() {
		t.Fatal("deletionTimestamp not set; the finalizer is not holding the object")
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile (deletion): %v", err)
	}

	var gone v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &gone); err == nil {
		t.Fatalf("CR still present after Retain deletion: finalizers=%v", gone.Finalizers)
	}
}

// TestMysqlDatabase_EnvtestDeletePolicyIsOptIn asserts that switching to
// Delete is an explicit, accepted spec change — and that it is the only way
// to express it.
func TestMysqlDatabase_EnvtestDeletePolicyIsOptIn(t *testing.T) {
	ns := createNamespace(t, "mydb-delete-optin")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	cr.Spec.DeletionPolicy = v1beta1.DeletionPolicyDelete
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create with deletionPolicy=Delete: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })

	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "tenant-acme"}, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Spec.DeletionPolicy != v1beta1.DeletionPolicyDelete {
		t.Fatalf("spec.deletionPolicy = %q, want Delete", got.Spec.DeletionPolicy)
	}

	// A near-miss value is rejected outright rather than silently coerced.
	bad := newMysqlDatabaseCR(ns, "tenant-nearmiss")
	bad.Spec.DeletionPolicy = "delete"
	if err := k8sClient.Create(ctx, bad); err == nil {
		_ = k8sClient.Delete(ctx, bad)
		t.Fatal("API server accepted deletionPolicy=delete; the enum must reject it")
	}
}

// TestMysqlDatabase_EnvtestOwnerSecretIsNeverEchoed keeps the no-credential
// -in-status rule honest at the API boundary. The group exists and names an
// active site that does not resolve to a promotable site, so the reconciler
// reads the owner Secret, validates it, stamps Applying and then fails the
// admin connection *before* dialing — every status-writing path that could
// echo Secret bytes executes, while the no-dial invariant still holds.
// Without the group, reconciliation would stop at Pending(GroupNotYetCreated)
// before ever reading the Secret, and the test would prove nothing.
func TestMysqlDatabase_EnvtestOwnerSecretIsNeverEchoed(t *testing.T) {
	ns := createNamespace(t, "mydb-nosecret")

	const password = "correct-horse-battery-staple"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "acme-mysql-owner", Namespace: ns},
		Data:       map[string][]byte{"username": []byte("acme_app"), "password": []byte(password)},
	}
	if err := k8sClient.Create(ctx, secret); err != nil {
		t.Fatalf("create owner secret: %v", err)
	}
	operator := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-operator", Namespace: ns},
		Data: map[string][]byte{
			"username":            []byte("operator"),
			"password":            []byte("op-pw"),
			"MYSQL_ROOT_PASSWORD": []byte("root-pw"),
		},
	}
	if err := k8sClient.Create(ctx, operator); err != nil {
		t.Fatalf("create operator secret: %v", err)
	}

	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "main", Namespace: ns},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-operator"},
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", ServerID: 101, Zone: "main-dc1", LoadBalancerIP: "203.0.113.1",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc1"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
				{Name: "dc2", ServerID: 102, Zone: "main-dc2", LoadBalancerIP: "203.0.113.2",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc2"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
			},
			DNS: v1beta1.DNSSpec{Hostname: "main.az.example.com", TTLSeconds: 60},
		},
	}
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatalf("create group: %v", err)
	}
	fg.Status.ActiveSite = "nowhere" // resolves to no promotable site: no dial
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatalf("update group status: %v", err)
	}

	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}

	r := newMysqlDatabaseReconciler(t)
	nn := types.NamespacedName{Namespace: ns, Name: "tenant-acme"}
	t.Cleanup(func() { deleteAndDrainFinalizer(t, r, nn) })
	for range 2 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}

	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.Phase != v1beta1.MysqlDatabasePhasePending {
		t.Fatalf("phase = %q, want Pending for an unreachable primary", got.Status.Phase)
	}
	// The write-ahead record is stamped only once a connection is open: a
	// CR that never connected records no owner and creates no authority to
	// drop same-named objects later.
	if got.Status.OwnerUser != "" {
		t.Fatalf("status.ownerUser = %q without a connection, want empty", got.Status.OwnerUser)
	}
	if got.Status.DatabaseCreated {
		t.Fatal("status.databaseCreated stamped without a connection")
	}
	rendered := fmt.Sprintf("%+v", got.Status)
	if strings.Contains(rendered, password) {
		t.Fatalf("status leaked the owner password: %s", rendered)
	}
	if strings.Contains(rendered, "op-pw") || strings.Contains(rendered, "root-pw") {
		t.Fatalf("status leaked a group credential: %s", rendered)
	}

	// Proof the owner Secret really is read on this path: removing its
	// password key changes the verdict to OwnerSecretIncomplete.
	var s corev1.Secret
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "acme-mysql-owner"}, &s); err != nil {
		t.Fatalf("get owner secret: %v", err)
	}
	delete(s.Data, "password")
	if err := k8sClient.Update(ctx, &s); err != nil {
		t.Fatalf("update owner secret: %v", err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile after secret change: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if cond := mysqlDatabaseReadyCondition(&got); cond == nil || cond.Reason != "OwnerSecretIncomplete" {
		t.Fatalf("Ready condition = %+v, want OwnerSecretIncomplete — the Secret read is what must produce it", cond)
	}
	rendered = fmt.Sprintf("%+v", got.Status)
	if strings.Contains(rendered, password) {
		t.Fatalf("status leaked the owner password: %s", rendered)
	}
}

// The reconciler's own status writes must not wake it. An unreachable
// primary parks the CR in Pending with a message that carries the dial
// error, which differs on every attempt here as a real network error can;
// a controller that reacts to its own status write dials the primary as fast
// as the write lands instead of waiting out the Pending requeue. A spec or
// annotation change still wakes it at once.
func TestMysqlDatabase_StatusWritesDoNotWakeTheReconciler(t *testing.T) {
	ns := createNamespace(t, "mydb-wake")
	for _, s := range []*corev1.Secret{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "acme-mysql-owner", Namespace: ns},
			Data:       map[string][]byte{"username": []byte("acme_app"), "password": []byte("pw")},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "mysql-operator", Namespace: ns},
			Data:       map[string][]byte{"username": []byte("operator"), "password": []byte("op-pw")},
		},
	} {
		if err := k8sClient.Create(ctx, s); err != nil {
			t.Fatalf("create secret %s: %v", s.Name, err)
		}
	}
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "main", Namespace: ns},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-operator"},
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", ServerID: 101, Zone: "main-dc1", LoadBalancerIP: "203.0.113.1",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc1"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
				{Name: "dc2", ServerID: 102, Zone: "main-dc2", LoadBalancerIP: "203.0.113.2",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc2"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
			},
			DNS: v1beta1.DNSSpec{Hostname: "main.az.example.com", TTLSeconds: 60},
		},
	}
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatalf("create group: %v", err)
	}
	fg.Status.ActiveSite = "dc1"
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatalf("update group status: %v", err)
	}

	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatalf("create MysqlDatabase: %v", err)
	}
	nn := types.NamespacedName{Namespace: ns, Name: cr.Name}
	drain := newMysqlDatabaseReconciler(t)
	t.Cleanup(func() { deleteAndDrainFinalizer(t, drain, nn) })

	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: &skip},
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var dials atomic.Int64
	var firstDialAt atomic.Int64 // unix nanos
	r := &controller.MysqlDatabaseReconciler{
		Client:   mgr.GetClient(),
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(1024),
		OpenDB: func(user, password, addr, tlsConfigName string) (*sql.DB, error) {
			firstDialAt.CompareAndSwap(0, time.Now().UnixNano())
			return nil, fmt.Errorf("dial tcp %s: connection refused (attempt %d)", addr, dials.Add(1))
		},
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	mgrCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mgrCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
	})

	// A Pending retry comes back no sooner than 15s after the attempt that
	// scheduled it (pendingRequeueDelay: [15s, 45s)). Every wake below must
	// land before the earliest retry the first attempt scheduled, or a
	// broken watch would pass on the timer instead.
	const minPendingRetry = 15 * time.Second
	waitForDial := func(after int64, why string, byRetry bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		if byRetry {
			deadline = time.Unix(0, firstDialAt.Load()).Add(minPendingRetry - 500*time.Millisecond)
		}
		for dials.Load() <= after {
			if time.Now().After(deadline) {
				t.Fatalf("the MysqlDatabase was not reconciled %s before the earliest scheduled retry", why)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	// waitForStatus waits until the attempt's Pending message is persisted,
	// so the next edit does not race that status write.
	waitForStatus := func(attempt int64) *v1beta1.MysqlDatabase {
		t.Helper()
		want := fmt.Sprintf("(attempt %d)", attempt)
		deadline := time.Now().Add(10 * time.Second)
		for {
			var got v1beta1.MysqlDatabase
			if err := k8sClient.Get(ctx, nn, &got); err != nil {
				t.Fatal(err)
			}
			if c := mysqlDatabaseReadyCondition(&got); c != nil && c.Reason == v1beta1.ReasonPrimaryUnavailable &&
				strings.Contains(c.Message, want) {
				return &got
			}
			if time.Now().After(deadline) {
				t.Fatalf("status never recorded %s: %+v", want, mysqlDatabaseReadyCondition(&got))
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	waitForDial(0, "after create", false)
	// Each attempt writes a new Pending message. Give a loop time to show.
	time.Sleep(3 * time.Second)
	if n := dials.Load(); n > 1 {
		t.Fatalf("the primary was dialled %d times within 3s of one create: the reconciler reacts to its own status writes", n)
	}
	got := waitForStatus(1)

	// A spec change still wakes it at once.
	base := got.DeepCopy()
	got.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{"SELECT"}}}
	if err := k8sClient.Patch(ctx, got, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	waitForDial(1, "after a spec change", true)
	got = waitForStatus(2)

	// So does an annotation, the usual manual poke.
	base = got.DeepCopy()
	got.Annotations = map[string]string{"example.com/poke": "1"}
	if err := k8sClient.Patch(ctx, got, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	waitForDial(2, "after an annotation change", true)
	waitForStatus(3)

	// A group Secret can reserve an existing tenant name without any edit
	// to the tenant or its own Secret. The watch must beat the retry timer.
	var secret corev1.Secret
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "mysql-operator"}, &secret); err != nil {
		t.Fatal(err)
	}
	secret.Data["username"] = []byte("acme_app")
	if err := k8sClient.Update(ctx, &secret); err != nil {
		t.Fatal(err)
	}
	deadline := time.Unix(0, firstDialAt.Load()).Add(minPendingRetry - 500*time.Millisecond)
	for time.Now().Before(deadline) {
		var current v1beta1.MysqlDatabase
		if err := k8sClient.Get(ctx, nn, &current); err != nil {
			t.Fatal(err)
		}
		if c := mysqlDatabaseReadyCondition(&current); c != nil && c.Reason == v1beta1.ReasonOwnerUserReserved {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("group Secret change did not flag the reserved owner before the retry timer")
}
