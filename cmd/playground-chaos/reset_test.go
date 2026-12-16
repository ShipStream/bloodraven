package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
)

func TestResetNormalizationPhaseOrdering(t *testing.T) {
	r := &resetter{}
	resetPhases := r.resetPhases()
	if len(resetPhases) < 2 {
		t.Fatalf("reset phase count = %d, want at least 2", len(resetPhases))
	}
	last := []string{resetPhases[len(resetPhases)-2].name, resetPhases[len(resetPhases)-1].name}
	if !reflect.DeepEqual(last, []string{"wait healthy baseline", "normalize fresh baseline"}) {
		t.Fatalf("final reset phases = %v, want initial baseline then normalization", last)
	}

	normalization := r.normalizationPhases()
	var names []string
	for _, phase := range normalization {
		names = append(names, phase.name)
	}
	want := []string{"scale operator down", "clear MFG failover status", "start operator", "wait healthy baseline"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("normalization phases = %v, want %v", names, want)
	}
}

func TestRunResetPhasesStopsOnFirstError(t *testing.T) {
	r := &resetter{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	boom := errors.New("boom")
	var calls []string
	phase := func(name string, err error) resetPhase {
		return resetPhase{name: name, fn: func(context.Context, []v1beta1.SiteSpec) error {
			calls = append(calls, name)
			return err
		}}
	}
	err := r.runPhases(context.Background(), nil, []resetPhase{
		phase("scale operator down", nil),
		phase("clear MFG status", boom),
		phase("start operator", nil),
	})
	if !errors.Is(err, boom) {
		t.Fatalf("runPhases() error = %v, want %v", err, boom)
	}
	if !reflect.DeepEqual(calls, []string{"scale operator down", "clear MFG status"}) {
		t.Fatalf("phase calls = %v, want stop at first error", calls)
	}
}

func TestEscapeSQLString(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "plain", in: "replicator", want: "replicator"},
		{name: "single quote", in: "rep'licator", want: "rep''licator"},
		{name: "backslash", in: `rep\licator`, want: `rep\\licator`},
		{name: "backslash quote", in: `rep\'licator`, want: `rep\\''licator`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := escapeSQLString(tc.in); got != tc.want {
				t.Fatalf("escapeSQLString(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestNodeStorageWipePathsUsesFailoverGroup(t *testing.T) {
	r := &resetter{fg: "dragonfly"}
	sites := []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}}

	got := r.nodeStorageWipePaths(sites)
	want := []string{
		"'/var/lib/rancher/k3s/storage/manual-mysql-dragonfly-iad-data'",
		"'/var/lib/rancher/k3s/storage/manual-mysql-dragonfly-pdx-data'",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("nodeStorageWipePaths() = %#v, want %#v", got, want)
	}
	for _, path := range got {
		if path == "'/var/lib/rancher/k3s/storage/manual-mysql-playground-*'" {
			t.Fatalf("wipe path still targets default playground glob: %#v", got)
		}
		if path == "/var/lib/rancher/k3s/storage/pvc-*" {
			t.Fatalf("wipe path must not delete unrelated local-path PVC data: %#v", got)
		}
	}
}

func TestPVClaimScopeMatchesOwnedPVCsOnly(t *testing.T) {
	owned := map[string]struct{}{"mysql-dragonfly-iad-data": {}}
	pv := &corev1.PersistentVolume{
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: "bloodraven-playground", Name: "mysql-dragonfly-iad-data"},
		},
	}
	if !pvClaimOwnedBy(pv, "bloodraven-playground", owned) {
		t.Fatal("expected PV claim to match owned MySQL PVC")
	}

	pv.Spec.ClaimRef.Name = "counter-app-data"
	if pvClaimOwnedBy(pv, "bloodraven-playground", owned) {
		t.Fatal("unrelated PVC in same namespace must not be selected for PV deletion")
	}
}

func TestStuckWithFinalizersRequiresDeletionTimestamp(t *testing.T) {
	meta := metav1.ObjectMeta{Finalizers: []string{"kubernetes.io/pvc-protection"}}
	if stuckWithFinalizers(meta) {
		t.Fatal("resource with finalizers but no deletion timestamp must not be force-patched")
	}
	now := metav1.Now()
	meta.DeletionTimestamp = &now
	if !stuckWithFinalizers(meta) {
		t.Fatal("terminating resource with finalizers should be force-patch eligible")
	}
}

func TestPrepareSecretForApplyAlwaysOverridesNamespace(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "bloodraven-playground",
			ResourceVersion: "123",
			UID:             types.UID("old"),
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		},
	}

	prepareSecretForApply(secret, "custom-ns")

	if secret.Namespace != "custom-ns" {
		t.Fatalf("secret namespace = %q, want custom-ns", secret.Namespace)
	}
	if secret.ResourceVersion != "" || secret.UID != "" || secret.ManagedFields != nil {
		t.Fatalf("secret identity fields were not cleared: rv=%q uid=%q managed=%v", secret.ResourceVersion, secret.UID, secret.ManagedFields)
	}
}

func TestMFGStatusFieldsToClear(t *testing.T) {
	wipe := mfgStatusFieldsToClear(false)
	normalize := mfgStatusFieldsToClear(true)
	if !slices.Contains(wipe, "encryptionAtRest") {
		t.Fatalf("wipe pass fields %v must clear encryptionAtRest: the keyrings it describes are gone", wipe)
	}
	if slices.Contains(normalize, "encryptionAtRest") {
		t.Fatalf("normalization fields %v must keep encryptionAtRest on a live cluster", normalize)
	}
	if !slices.Contains(wipe, "pitrArchiveBindings") || slices.Contains(normalize, "pitrArchiveBindings") {
		t.Fatalf("only the wipe pass (fields %v, not %v) clears pitrArchiveBindings: it also deletes the snapshots they name", wipe, normalize)
	}
	if !slices.Contains(wipe, "storage") || slices.Contains(normalize, "storage") {
		t.Fatal("only a wipe removes the claims described by storage status")
	}
	for _, field := range []string{"restoreDamage", "restoreOfflineFence", "restoreReclones"} {
		if !slices.Contains(wipe, field) || slices.Contains(normalize, field) {
			t.Fatalf("only a wipe clears %s, which protects the stored MySQL dataset", field)
		}
	}
	if slices.Contains(wipe, "binlogSeal") || slices.Contains(normalize, "binlogSeal") {
		t.Fatal("keep the seal receipt so a retained annotation cannot replay after a reset")
	}
	if len(wipe) != len(normalize)+6 {
		t.Fatalf("unexpected difference between wipe fields %v and normalization fields %v", wipe, normalize)
	}

	// Every top-level status field the failover and planned-failover
	// engines write must be cleared by both passes: a leftover
	// plannedFailoverHold is hydrated as an automation hold on the fresh
	// cluster (O-m2).
	for _, f := range []string{"activeSite", "sites", "conditions", "topologyProblems", "bootstrapFailure", "lastFailover", "plannedFailover", "plannedFailoverHold", "updatePhase", "dragonfly"} {
		if !slices.Contains(wipe, f) || !slices.Contains(normalize, f) {
			t.Errorf("status field %q must be cleared by both passes (wipe %v, normalize %v)", f, wipe, normalize)
		}
	}

	// Every status field is classified: cleared, or kept for a stated
	// reason. A new status field fails here until someone decides.
	kept := map[string]string{
		"topologyGeneration":  "fences deployment leases across restarts; it must only grow",
		"observedGeneration":  "the spec generation the operator applied, not failover state; it never moves backwards",
		"restore":             "backup/restore history, not failover state",
		"restoreInPlace":      "backup/restore history, not failover state",
		"backupSchedules":     "backup scheduling state",
		"lastBackupTime":      "backup scheduling state",
		"pitr":                "backup/PITR state",
		"binlogSeal":          "historical receipt and request watermark for the retained annotation",
		"storage":             "cleared on wipe because the claim UIDs and capacities describe the removed volumes",
		"encryptionAtRest":    "cleared by the wipe pass only (asserted above)",
		"pitrArchiveBindings": "cleared by the wipe pass only (asserted above)",
		"rollout":             "the paced-rollout record of the group's workloads, which the reset keeps; the pacer re-derives it every pass",
		// fenceGate is split: its fields are classified below.
		"fenceGate":               "split: its pod records are cleared, its timing record is kept",
		"fenceGate/sidecarTiming": "the reconciler's record of the sidecar templates the reset leaves running; dropping it re-initialises it with legacyPossible set",
	}
	all := map[string]bool{}
	classify := func(prefix string, typ reflect.Type) {
		for i := 0; i < typ.NumField(); i++ {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			if name == "" || name == "-" {
				continue
			}
			name = prefix + name
			all[name] = true
			if _, ok := kept[name]; !ok && !slices.Contains(wipe, name) {
				t.Errorf("status field %q is neither cleared by the reset nor listed as kept", name)
			}
		}
	}
	classify("", reflect.TypeOf(v1beta1.MysqlFailoverGroupStatus{}))
	classify("fenceGate/", reflect.TypeOf(v1beta1.FenceGateStatus{}))
	for _, f := range wipe {
		if !all[f] {
			t.Errorf("reset clears %q, which is not a MysqlFailoverGroup status field", f)
		}
	}

	// The fence gate's pod records describe pods both passes delete; its
	// timing record describes the templates both passes keep.
	for _, f := range []string{"fenceGate/lastPrimary", "fenceGate/unresolvedFenceFailures"} {
		if !slices.Contains(wipe, f) || !slices.Contains(normalize, f) {
			t.Errorf("status field %q must be cleared by both passes (wipe %v, normalize %v)", f, wipe, normalize)
		}
	}
	for _, f := range []string{"fenceGate", "fenceGate/sidecarTiming"} {
		if slices.Contains(wipe, f) || slices.Contains(normalize, f) {
			t.Errorf("status field %q must survive both passes: the reconciler owns the timing record", f)
		}
	}
}

func TestStatusRemoveOps(t *testing.T) {
	status := map[string]any{
		"activeSite": "dc1",
		"fenceGate": map[string]any{
			"lastPrimary":   map[string]any{"site": "dc1", "pod": "mysql-a"},
			"sidecarTiming": map[string]any{"peers": 1},
		},
		"updatePhase": "",
	}
	got := statusRemoveOps(status, []string{
		"activeSite", "lastFailover", "updatePhase",
		"fenceGate/lastPrimary", "fenceGate/unresolvedFenceFailures",
		"sites/lastPrimary", // a path through a field that is absent
		"activeSite/x",      // a path through a field that is not an object
	})
	var paths []string
	for _, op := range got {
		if op.Op != "remove" {
			t.Errorf("op %+v is not a remove", op)
		}
		paths = append(paths, op.Path)
	}
	want := []string{"/status/activeSite", "/status/updatePhase", "/status/fenceGate/lastPrimary"}
	if !reflect.DeepEqual(paths, want) {
		t.Fatalf("remove paths = %v, want %v (only fields present, sidecarTiming untouched)", paths, want)
	}
	if ops := statusRemoveOps(map[string]any{}, mfgStatusFieldsToClear(false)); len(ops) != 0 {
		t.Fatalf("an empty status needs no patch, got %v", ops)
	}
}

func TestStaleKeySnapshotsKeepsDumpKeysOfLiveBackups(t *testing.T) {
	secret := func(name, app, backupUID string) corev1.Secret {
		s := corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app.kubernetes.io/name": app}}}
		if backupUID != "" {
			s.Labels["bloodraven.shipstream.io/mysqlbackup-uid"] = backupUID
		}
		return s
	}
	got := staleKeySnapshots([]corev1.Secret{
		secret("mysql-playground-pitr-key-0123456789", "mysql-pitr-key", ""),
		secret("mysqlbackup-live-dump-key-aaaaaaaa", "mysql-dump-key", "live-uid"),
		secret("mysqlbackup-gone-dump-key-bbbbbbbb", "mysql-dump-key", "gone-uid"),
		secret("mysqlbackup-unlabelled-dump-key", "mysql-dump-key", ""),
		func() corev1.Secret {
			s := secret("msc-dr-pitr-key-0123456789", "mysql-pitr-key", "")
			s.Labels["bloodraven.shipstream.io/standby-cluster-uid"] = "standby-uid"
			return s
		}(),
	}, map[types.UID]bool{"live-uid": true})
	var names []string
	for _, s := range got {
		names = append(names, s.Name)
	}
	want := []string{"mysql-playground-pitr-key-0123456789", "mysqlbackup-gone-dump-key-bbbbbbbb", "mysqlbackup-unlabelled-dump-key"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("stale key snapshots = %v, want %v", names, want)
	}
}

// The normalization pass runs against a live encrypted cluster: it must drop
// the bootstrap failover history but keep every escrow Secret reference.
func TestClearMFGFailoverStatusKeepsEncryptionAtRest(t *testing.T) {
	ctx := context.Background()
	r, mfg := newStatusResetter(t)

	if err := r.clearMFGFailoverStatus(ctx, nil); err != nil {
		t.Fatalf("clearMFGFailoverStatus: %v", err)
	}
	got, err := r.k.GetMFGNamed(ctx, r.namespace, r.fg)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status.EncryptionAtRest, mfg.Status.EncryptionAtRest) {
		t.Fatalf("encryptionAtRest = %+v, want it preserved exactly as %+v", got.Status.EncryptionAtRest, mfg.Status.EncryptionAtRest)
	}
	if got.Status.ActiveSite != "" || got.Status.LastFailoverTime() != nil || got.Status.LastFailoverTarget() != "" ||
		got.Status.PromotionGtidExecuted() != "" || got.Status.PlannedFailover != nil {
		t.Fatalf("failover history survived normalization: %+v", got.Status)
	}
	for _, a := range []string{v1beta1.PlannedFailoverAnnotation, v1beta1.PlannedFailoverTerminalAnnotation} {
		if v, ok := got.Annotations[a]; ok {
			t.Fatalf("annotation %s=%q survived normalization: a surviving request starts a new switchover", a, v)
		}
	}
	if got.Annotations["unrelated"] != "kept" {
		t.Fatalf("reset removed an unrelated annotation: %v", got.Annotations)
	}
	if got.Status.RestoreDamage == nil || got.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] == "" {
		t.Fatal("live normalization removed dataset protection")
	}

	if err := r.clearMFGStatus(ctx, nil); err != nil {
		t.Fatalf("clearMFGStatus: %v", err)
	}
	got, err = r.k.GetMFGNamed(ctx, r.namespace, r.fg)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.EncryptionAtRest != nil {
		t.Fatalf("wipe pass kept encryptionAtRest = %+v", got.Status.EncryptionAtRest)
	}
	if got.Status.RestoreDamage != nil || got.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] != "" {
		t.Fatal("wipe kept protection for the removed dataset")
	}
}

func newStatusResetter(t *testing.T) (*resetter, *v1beta1.MysqlFailoverGroup) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	failedOver := metav1.NewTime(metav1.Now().Rfc3339Copy().Time)
	mfg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: "playground", Annotations: map[string]string{
			// A Deferred request keeps its annotation; reset must drop it
			// with the status block it belongs to.
			v1beta1.PlannedFailoverAnnotation:            "pdx",
			v1beta1.PlannedFailoverTerminalAnnotation:    `{"schemaVersion":1,"runID":"r1","outcome":"Succeeded"}`,
			v1beta1.AwaitingPrimaryObservationAnnotation: "held",
			"unrelated": "kept",
		}},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite: "iad",
			LastFailover: &v1beta1.FailoverRecord{
				FailoverRecordRef:     v1beta1.FailoverRecordRef{Time: &failedOver, Target: "iad"},
				PromotionGtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
			},
			PlannedFailover: &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseSucceeded},
			RestoreDamage:   &v1beta1.RestoreDamageStatus{Site: "iad", RunID: "restore", OriginRunID: "restore", Since: failedOver},
			EncryptionAtRest: &v1beta1.EncryptionAtRestStatus{
				ObservedGeneration: 3,
				Sites: []v1beta1.SiteEncryptionStatus{
					{Name: "iad", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-orders-iad-keyring-v2", KeyringVersion: 2, KeyringDigest: "sha256:aa"},
					{Name: "pdx", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-orders-pdx-keyring-v1", KeyringVersion: 1, KeyringDigest: "sha256:bb"},
				},
			},
		},
	}
	k := &pgkube.Client{
		Controller: ctrlfake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
			WithObjects(mfg.DeepCopy()).
			Build(),
	}
	r := &resetter{k: k, namespace: mfg.Namespace, fg: mfg.Name, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return r, mfg
}

func TestDeploymentRolledOut(t *testing.T) {
	done := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}
	for _, tc := range []struct {
		name   string
		status func(*appsv1.DeploymentStatus)
		want   bool
	}{
		{name: "rolled out", status: func(*appsv1.DeploymentStatus) {}, want: true},
		// Right after the patch the controller has not seen the new
		// generation, and the old pod still counts as available.
		{name: "generation not observed", status: func(s *appsv1.DeploymentStatus) { s.ObservedGeneration = 2 }},
		{name: "new pod not created", status: func(s *appsv1.DeploymentStatus) { s.UpdatedReplicas = 0 }},
		{name: "old pod still running", status: func(s *appsv1.DeploymentStatus) { s.Replicas = 2 }},
		{name: "new pod not available", status: func(s *appsv1.DeploymentStatus) { s.AvailableReplicas = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dep := &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Replicas: ptr(int32(1))}, Status: done}
			tc.status(&dep.Status)
			if got := deploymentRolledOut(dep, 3); got != tc.want {
				t.Fatalf("deploymentRolledOut() = %v, want %v (status %+v)", got, tc.want, dep.Status)
			}
		})
	}
}

func TestResetLocalPathProvisionerPhases(t *testing.T) {
	const k3sHelperPod = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: helper-pod\nspec:\n  containers:\n  - name: helper-pod\n    image: busybox\n"
	provisioner := func(ns string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: pgkube.LocalPathProvisionerDeployment, Namespace: ns},
			Spec:       appsv1.DeploymentSpec{Replicas: ptr(int32(1))},
			Status:     appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
		}
	}
	config := func(ns string, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: pgkube.LocalPathConfigMap, Namespace: ns}, Data: data}
	}
	cs := k8sfake.NewSimpleClientset(
		config("kube-system", map[string]string{pgkube.LocalPathHelperPodKey: k3sHelperPod}), provisioner("kube-system"),
		config("local-path-storage", map[string]string{pgkube.LocalPathHelperPodKey: k3sHelperPod}), provisioner("local-path-storage"),
		// Same name, no provisioner beside it: not touched.
		config("leftover", map[string]string{"config.json": "{}"}),
		// A provisioner whose template the reset cannot change: warned
		// about, restarted, never edited.
		config("old-layout", map[string]string{"config.json": "{}"}), provisioner("old-layout"),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "coredns", Namespace: "kube-system"}},
	)
	r := &resetter{k: &pgkube.Client{Kubernetes: cs}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	patched := func() []string {
		var out []string
		for _, a := range cs.Actions() {
			if p, ok := a.(k8stesting.PatchAction); ok {
				out = append(out, p.GetResource().Resource+"/"+p.GetNamespace())
			}
		}
		cs.ClearActions()
		return out
	}

	if err := r.tolerateTaintsInLocalPathHelper(ctx, nil); err != nil {
		t.Fatalf("tolerate phase: %v", err)
	}
	got := patched()
	slices.Sort(got)
	want := []string{"configmaps/kube-system", "configmaps/local-path-storage", "deployments/kube-system", "deployments/local-path-storage"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tolerate phase patched %v, want %v", got, want)
	}
	for _, ns := range []string{"kube-system", "local-path-storage"} {
		cm, _ := cs.CoreV1().ConfigMaps(ns).Get(ctx, pgkube.LocalPathConfigMap, metav1.GetOptions{})
		if !strings.Contains(cm.Data[pgkube.LocalPathHelperPodKey], "operator: Exists") {
			t.Errorf("%s template not changed:\n%s", ns, cm.Data[pgkube.LocalPathHelperPodKey])
		}
		dep, _ := cs.AppsV1().Deployments(ns).Get(ctx, pgkube.LocalPathProvisionerDeployment, metav1.GetOptions{})
		if got, want := dep.Spec.Template.Annotations[pgkube.LocalPathHelperDigestAnnotation], pgkube.HelperPodDigest(cm.Data[pgkube.LocalPathHelperPodKey]); got != want {
			t.Errorf("%s digest annotation = %q, want %q", ns, got, want)
		}
	}

	// A provisioner that already runs the template is left alone.
	if err := r.tolerateTaintsInLocalPathHelper(ctx, nil); err != nil {
		t.Fatalf("second tolerate phase: %v", err)
	}
	if got := patched(); len(got) != 0 {
		t.Fatalf("second tolerate phase patched %v, want nothing", got)
	}

	if err := r.restartLocalPathProvisioner(ctx, nil); err != nil {
		t.Fatalf("restart phase: %v", err)
	}
	got = patched()
	slices.Sort(got)
	if want := []string{"deployments/kube-system", "deployments/local-path-storage", "deployments/old-layout"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("restart phase patched %v, want %v", got, want)
	}
	cm, _ := cs.CoreV1().ConfigMaps("leftover").Get(ctx, pgkube.LocalPathConfigMap, metav1.GetOptions{})
	if !reflect.DeepEqual(cm.Data, map[string]string{"config.json": "{}"}) {
		t.Errorf("leftover ConfigMap changed: %v", cm.Data)
	}
}

func TestResetLocalPathProvisionerPhasesWithoutLocalPath(t *testing.T) {
	r := &resetter{k: &pgkube.Client{Kubernetes: k8sfake.NewSimpleClientset()}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := r.tolerateTaintsInLocalPathHelper(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := r.restartLocalPathProvisioner(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestResetToleratesLocalPathHelperBeforeTakingAnythingDown(t *testing.T) {
	r := &resetter{}
	phases := r.resetPhases()
	if phases[0].name != "make local-path helper pod tolerate taints" {
		t.Fatalf("first reset phase = %q, want the local-path helper change before anything is scaled down or deleted", phases[0].name)
	}
}

func TestRetryResetStartupFence(t *testing.T) {
	fenced := &mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
	otherOption := &mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --secure-file-priv option"}
	denied := &mysqldriver.MySQLError{Number: 1045, Message: "Access denied"}
	for _, tc := range []struct {
		name          string
		first, second error
		cancel        bool
		calls         int
		want          error
	}{
		{"success", nil, nil, false, 1, nil},
		{"startup fence", fenced, nil, false, 2, nil},
		{"persistent fence", fenced, fenced, false, 2, fenced},
		{"retry failed", fenced, denied, false, 2, denied},
		{"other option", otherOption, nil, false, 1, otherOption},
		{"other error", denied, nil, false, 1, denied},
		{"cancelled", fenced, nil, true, 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			err := retryResetStartupFence(ctx, func() error {
				calls++
				if calls == 1 {
					if tc.cancel {
						cancel()
					}
					return tc.first
				}
				return tc.second
			})
			if calls != tc.calls || !errors.Is(err, tc.want) {
				t.Fatalf("calls=%d err=%v, want %d and %v", calls, err, tc.calls, tc.want)
			}
		})
	}
}
