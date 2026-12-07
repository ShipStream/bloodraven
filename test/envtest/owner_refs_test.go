//go:build envtest

package envtest

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

// v1alpha1Ref is an owner reference as a release before v1.8.0 wrote it.
func v1alpha1Ref(owner client.Object, kind string) metav1.OwnerReference {
	yes := true
	return metav1.OwnerReference{APIVersion: v1beta1.DeprecatedGroupVersion.String(), Kind: kind, Name: owner.GetName(), UID: owner.GetUID(),
		Controller: &yes, BlockOwnerDeletion: &yes}
}

func podTemplate() corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "x"}},
		Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
}

// groupDependents returns one object of each kind the operator creates for a
// group, owned by owner through v1alpha1, not yet created.
func groupDependents(ns string, owner client.Object) []client.Object {
	ref := []metav1.OwnerReference{v1alpha1Ref(owner, "MysqlFailoverGroup")}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: ref}
	}
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	minAvailable := intstr.FromInt32(1)
	return []client.Object{
		&corev1.ConfigMap{ObjectMeta: meta("mysql-lion-dc1-config")},
		&corev1.Secret{ObjectMeta: meta("lion-dragonfly-password")},
		&corev1.PersistentVolumeClaim{ObjectMeta: meta("mysql-lion-dc1-data"), Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		}},
		&corev1.Service{ObjectMeta: meta("mysql-lion-dc1"), Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 3306}}}},
		&appsv1.StatefulSet{ObjectMeta: meta("lion-dragonfly-dc1"), Spec: appsv1.StatefulSetSpec{Selector: selector, Template: func() corev1.PodTemplateSpec {
			p := podTemplate()
			p.Spec.RestartPolicy = corev1.RestartPolicyAlways
			return p
		}()}},
		&batchv1.Job{ObjectMeta: meta("lion-restore"), Spec: batchv1.JobSpec{Template: podTemplate()}},
		&batchv1.CronJob{ObjectMeta: meta("lion-backup-nightly"), Spec: batchv1.CronJobSpec{Schedule: "0 3 * * *",
			JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: podTemplate()}}}},
		&policyv1.PodDisruptionBudget{ObjectMeta: meta("mysql-lion"), Spec: policyv1.PodDisruptionBudgetSpec{Selector: selector, MinAvailable: &minAvailable}},
		&coordinationv1.Lease{ObjectMeta: meta("lion-deploy-lease")},
		&corev1.ServiceAccount{ObjectMeta: meta("lion-schedule-trigger")},
		&rbacv1.Role{ObjectMeta: meta("lion-schedule-trigger")},
		&rbacv1.RoleBinding{ObjectMeta: meta("lion-schedule-trigger"),
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "lion-schedule-trigger"}},
	}
}

func createAll(t *testing.T, c client.Client, objs []client.Object) {
	t.Helper()
	for _, obj := range objs {
		if err := c.Create(ctx, obj); err != nil {
			t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
		}
	}
}

// assertOwnerRefsAt checks that the first owner reference of every object
// names apiVersion, and that nothing else of it changed.
func assertOwnerRefsAt(t *testing.T, c client.Client, objs []client.Object, apiVersion string) {
	t.Helper()
	for _, want := range objs {
		got := want.DeepCopyObject().(client.Object)
		if err := c.Get(ctx, client.ObjectKeyFromObject(want), got); err != nil {
			t.Fatalf("get %T %s: %v", want, want.GetName(), err)
		}
		refs, was := got.GetOwnerReferences(), want.GetOwnerReferences()
		if len(refs) != len(was) {
			t.Fatalf("%T %s has %d owner references, had %d", got, got.GetName(), len(refs), len(was))
		}
		r, w := refs[0], was[0]
		if r.APIVersion != apiVersion {
			t.Errorf("%T %s names its owner through %s, want %s", got, got.GetName(), r.APIVersion, apiVersion)
		}
		if r.UID != w.UID || r.Kind != w.Kind || r.Name != w.Name || *r.Controller != *w.Controller || *r.BlockOwnerDeletion != *w.BlockOwnerDeletion {
			t.Errorf("%T %s: the reference changed beyond its apiVersion: %+v, was %+v", got, got.GetName(), r, w)
		}
		if got.GetGeneration() != want.GetGeneration() {
			t.Errorf("%T %s: generation %d, was %d", got, got.GetName(), got.GetGeneration(), want.GetGeneration())
		}
	}
}

func assertOwnerRefsRewritten(t *testing.T, c client.Client, objs []client.Object) {
	t.Helper()
	assertOwnerRefsAt(t, c, objs, ownerrefs.Target)
}

// v170Dependents creates objects owned by the v1.7.0 fixtures through
// v1alpha1, as v1.7.0 created them.
func v170Dependents(e *upgradeEnv, ns string) []client.Object {
	e.t.Helper()
	fg := &v1beta1.MysqlFailoverGroup{}
	if err := e.admin.Get(ctx, types.NamespacedName{Namespace: ns, Name: "playground"}, fg); err != nil {
		e.t.Fatal(err)
	}
	backup := &v1beta1.MysqlBackup{}
	if err := e.admin.Get(ctx, types.NamespacedName{Namespace: ns, Name: "upgrade-e2e"}, backup); err != nil {
		e.t.Fatal(err)
	}
	objs := []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "mysql-playground-iad-config", Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(fg, "MysqlFailoverGroup")}}},
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "mysqlbackup-upgrade-e2e", Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(backup, "MysqlBackup")}}, Spec: batchv1.JobSpec{Template: podTemplate()}},
	}
	createAll(e.t, e.admin, objs)
	return objs
}

// #300: the operator rewrites the owner references to each owner it
// reconciles, for every kind it owns, including the ones it only creates.
// envtest runs no garbage collector, so what the rewrite is for (a delete of
// the owner collecting its dependents once v1alpha1 is no longer served) is
// not proven here, nor by the upgrade E2E: scenario 74 proves only that
// the references are rewritten in place before migrate-storage. The release
// that removes v1alpha1 must prove the collection in a kind E2E.
func TestEnvtest_OperatorRewritesOwnerReferences(t *testing.T) {
	ns := "envtest-owner-refs"
	ensureNamespace(t, ns)
	fg := newTestFG(ns)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	other := newTestFG(ns)
	other.Name = "tiger"
	if err := k8sClient.Create(ctx, other); err != nil {
		t.Fatal(err)
	}

	backup := &v1beta1.MysqlBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "nightly-1", Namespace: ns, OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(fg, "MysqlFailoverGroup")}},
		Spec:       v1beta1.MysqlBackupSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: fg.Name}, ProfileName: "nightly"},
	}
	groupDeps := append(groupDependents(ns, fg), backup)
	createAll(t, k8sClient, groupDeps)
	backupDeps := []client.Object{
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "mysqlbackup-nightly-1", Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(backup, "MysqlBackup")}}, Spec: batchv1.JobSpec{Template: podTemplate()}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mysqlbackup-nightly-1-key", Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(backup, "MysqlBackup")}}},
	}
	createAll(t, k8sClient, backupDeps)
	// A dependent of another group is not this reconcile's to rewrite.
	otherDeps := []client.Object{&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "mysql-tiger-dc1-config", Namespace: ns,
		OwnerReferences: []metav1.OwnerReference{v1alpha1Ref(other, "MysqlFailoverGroup")}}}}
	createAll(t, k8sClient, otherDeps)

	// The group's reconcile. It stops early (there is no credentials
	// Secret), after the rewrite.
	r := &controller.MysqlFailoverGroupReconciler{Client: k8sClient, APIReader: k8sClient, Scheme: scheme, Recorder: record.NewFakeRecorder(100)}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fg)}); err != nil {
		t.Logf("group reconcile: %v", err)
	}
	assertOwnerRefsRewritten(t, k8sClient, groupDeps)
	assertOwnerRefsAt(t, k8sClient, backupDeps, v1beta1.DeprecatedGroupVersion.String())
	assertOwnerRefsAt(t, k8sClient, otherDeps, v1beta1.DeprecatedGroupVersion.String())

	// The backup's reconcile rewrites its Job and Secret, whatever else
	// it then does with a backup whose profile does not exist.
	br := &controller.MysqlBackupReconciler{Client: k8sClient, APIReader: k8sClient, Scheme: scheme, Recorder: record.NewFakeRecorder(100)}
	if _, err := br.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(backup)}); err != nil {
		t.Logf("backup reconcile: %v", err)
	}
	assertOwnerRefsRewritten(t, k8sClient, backupDeps)

	// The scan of the operator's check at start and of migrate-storage
	// finds only the other group's dependent.
	md, err := metadata.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	scan, err := ownerrefs.Find(ctx, md, ns)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Stale) != 1 || scan.Stale[0].Name != "mysql-tiger-dc1-config" {
		t.Fatalf("stale dependents after the reconciles: %v", scan.Stale)
	}
	if len(scan.Unchecked) != 0 {
		t.Fatalf("kinds not checked: %v", scan.Unchecked)
	}
	if err := ownerrefs.Rewrite(ctx, md, scan.Stale[0]); err != nil {
		t.Fatal(err)
	}
	assertOwnerRefsRewritten(t, k8sClient, otherDeps)
}
