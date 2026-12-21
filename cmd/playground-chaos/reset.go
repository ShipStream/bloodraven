package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/scenarios"
)

const (
	operatorDeployment          = "bloodraven"
	mysqlSelector               = "app.kubernetes.io/name=mysql"
	operatorSelector            = "app.kubernetes.io/name=bloodraven"
	resetBaselineStableDuration = 20 * time.Second
)

type resetter struct {
	k          *pgkube.Client
	namespace  string
	fg         string
	resultsDir string
	logger     *slog.Logger
	repoRoot   string
	runtime    string
}

type resetPhase struct {
	name string
	fn   func(context.Context, []v1beta1.SiteSpec) error
}

func resetPlayground(kubeconfig, kctx, namespace, fg, resultsDir string, logger *slog.Logger) int {
	k, err := loadKube(kubeconfig, kctx, false)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		if isGuardErr(err) {
			return exitGuard
		}
		return exitEnvironment
	}
	ctx, stop := context.WithTimeout(context.Background(), 15*time.Minute)
	defer stop()

	repoRoot, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "reset: get cwd:", err)
		return exitEnvironment
	}
	r := &resetter{
		k:          k,
		namespace:  namespace,
		fg:         fg,
		resultsDir: resultsDir,
		logger:     logger,
		repoRoot:   repoRoot,
		runtime:    containerRuntime(),
	}
	if err := r.run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "reset:", err)
		if capErr := r.persistFailure(context.Background(), err); capErr != nil {
			fmt.Fprintln(os.Stderr, "reset: forensic capture failed:", capErr)
		}
		return exitFailure
	}
	return exitOK
}

func (r *resetter) run(ctx context.Context) error {
	r.info("context %s", r.k.CurrentCtx)
	mfg, err := r.k.GetMFGNamed(ctx, r.namespace, r.fg)
	if err != nil {
		return fmt.Errorf("get MFG: %w", err)
	}
	sites := mfg.Spec.Sites
	if len(sites) == 0 {
		return fmt.Errorf("MFG has no spec.sites")
	}

	if err := r.runPhases(ctx, sites, r.resetPhases()); err != nil {
		return err
	}
	r.info("reset complete")
	return nil
}

func (r *resetter) resetPhases() []resetPhase {
	return []resetPhase{
		{"make local-path helper pod tolerate taints", r.tolerateTaintsInLocalPathHelper},
		{"scale operator down", r.scaleOperatorDown},
		{"scale MySQL down", r.scaleMysqlDown},
		{"sync MySQL deployment specs", r.syncMySQLDeploymentSpecs},
		{"clear chaos marker and taints", r.clearTransientState},
		{"delete PVCs and PVs", r.deleteStorage},
		{"wipe node hostPath storage", r.wipeNodeStorage},
		{"restart local-path-provisioner", r.restartLocalPathProvisioner},
		{"reapply mysql secret", r.reapplyMysqlSecret},
		{"clear MFG status", r.clearMFGStatus},
		{"delete PITR key snapshots", r.deleteKeySnapshots},
		{"recreate PVCs", r.recreatePVCs},
		{"bind deterministic PVs", r.bindPVs},
		{"start MySQL", r.startMySQL},
		{"create replication users", r.createReplicationUsers},
		{"start operator", r.startOperator},
		{"wait healthy baseline", r.waitBaseline},
		{"normalize fresh baseline", r.normalizeFreshBaseline},
	}
}

func (r *resetter) runPhases(ctx context.Context, sites []v1beta1.SiteSpec, phases []resetPhase) error {
	for _, phase := range phases {
		r.info("%s...", phase.name)
		if err := phase.fn(ctx, sites); err != nil {
			return fmt.Errorf("%s: %w", phase.name, err)
		}
	}
	return nil
}

// normalizeFreshBaseline removes the failover stamp produced while the
// operator resolves the all-writable shape of newly initialized MySQL pods.
// Restarting after the cluster has converged lets the manager discover the
// existing primary without recording bootstrap as an operational failover.
func (r *resetter) normalizeFreshBaseline(ctx context.Context, sites []v1beta1.SiteSpec) error {
	return r.runPhases(ctx, sites, r.normalizationPhases())
}

func (r *resetter) normalizationPhases() []resetPhase {
	return []resetPhase{
		{"scale operator down", r.scaleOperatorDown},
		{"clear MFG failover status", r.clearMFGFailoverStatus},
		{"start operator", r.startOperator},
		{"wait healthy baseline", r.waitBaseline},
	}
}

func (r *resetter) scaleOperatorDown(ctx context.Context, _ []v1beta1.SiteSpec) error {
	if err := r.scaleDeploymentIfExists(ctx, operatorDeployment, 0); err != nil {
		return err
	}
	return r.waitPodsGone(ctx, operatorSelector, 45*time.Second)
}

func (r *resetter) scaleMysqlDown(ctx context.Context, sites []v1beta1.SiteSpec) error {
	for _, site := range sites {
		if err := r.scaleDeploymentIfExists(ctx, pgkube.MysqlDeploymentName(r.fg, site.Name), 0); err != nil {
			return err
		}
	}
	if err := r.waitPodsGone(ctx, mysqlSelector, 90*time.Second); err != nil {
		r.warn("force-deleting lingering MySQL pods after scale-down timeout: %v", err)
		zero := int64(0)
		pods, listErr := r.k.Kubernetes.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: mysqlSelector})
		if listErr != nil {
			return listErr
		}
		for i := range pods.Items {
			if delErr := r.k.Kubernetes.CoreV1().Pods(r.namespace).Delete(ctx, pods.Items[i].Name, metav1.DeleteOptions{GracePeriodSeconds: &zero}); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
		return r.waitPodsGone(ctx, mysqlSelector, 45*time.Second)
	}
	return nil
}

func (r *resetter) syncMySQLDeploymentSpecs(ctx context.Context, _ []v1beta1.SiteSpec) error {
	mfg, err := r.k.GetMFGNamed(ctx, r.namespace, r.fg)
	if err != nil {
		return fmt.Errorf("get MFG: %w", err)
	}

	for _, site := range mfg.Spec.Sites {
		name := pgkube.MysqlDeploymentName(r.fg, site.Name)
		dep, err := r.k.Kubernetes.AppsV1().Deployments(r.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("get deployment %s: %w", name, err)
		}
		for i := range dep.Spec.Template.Spec.Containers {
			switch dep.Spec.Template.Spec.Containers[i].Name {
			case "mysql":
				dep.Spec.Template.Spec.Containers[i].Resources = site.Resources
			case "sidecar":
				dep.Spec.Template.Spec.Containers[i].Resources = mfg.Spec.Sidecar.Resources
			}
		}
		if _, err := r.k.Kubernetes.AppsV1().Deployments(r.namespace).Update(ctx, dep, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("update deployment %s: %w", name, err)
		}
	}
	return nil
}

func (r *resetter) clearTransientState(ctx context.Context, _ []v1beta1.SiteSpec) error {
	if err := r.k.ClearChaosMarkerNamed(ctx, r.namespace, r.fg); err != nil {
		return fmt.Errorf("clear chaos marker: %w", err)
	}
	return nil
}

func (r *resetter) deleteStorage(ctx context.Context, _ []v1beta1.SiteSpec) error {
	var errs []error
	pvcs, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: mysqlSelector})
	if err != nil {
		return err
	}
	ownedPVCs := pvcNameSet(pvcs.Items)
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete pvc %s: %w", pvc.Name, err))
		}
	}
	if err := r.waitNamedPVCsGone(ctx, ownedPVCs, 60*time.Second); err != nil {
		if forceErr := r.forceDeleteStuckPVCs(ctx, ownedPVCs); forceErr != nil {
			errs = append(errs, err)
			errs = append(errs, forceErr)
		} else if waitErr := r.waitNamedPVCsGone(ctx, ownedPVCs, 30*time.Second); waitErr != nil {
			errs = append(errs, err)
			errs = append(errs, waitErr)
		}
	}
	pvs, err := r.k.Kubernetes.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	ownedPVs := map[string]struct{}{}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		if !pvClaimOwnedBy(pv, r.namespace, ownedPVCs) {
			continue
		}
		ownedPVs[pv.Name] = struct{}{}
		if err := r.k.Kubernetes.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete pv %s: %w", pv.Name, err))
		}
	}
	if err := r.waitNamedPVsGone(ctx, ownedPVs, 60*time.Second); err != nil {
		if forceErr := r.forceDeleteStuckPVs(ctx, ownedPVs); forceErr != nil {
			errs = append(errs, err)
			errs = append(errs, forceErr)
		} else if waitErr := r.waitNamedPVsGone(ctx, ownedPVs, 30*time.Second); waitErr != nil {
			errs = append(errs, err)
			errs = append(errs, waitErr)
		}
	}
	return errors.Join(errs...)
}

func (r *resetter) wipeNodeStorage(ctx context.Context, sites []v1beta1.SiteSpec) error {
	if r.runtime == "" {
		r.warn("no docker/podman runtime found; skipping node hostPath wipe")
		return nil
	}
	nodes, err := r.k.ListNodes(ctx)
	if err != nil {
		return err
	}
	var errs []error
	wiped := 0
	for _, node := range nodes.Items {
		// k3d AND kind both name the node's kubelet container exactly after
		// the Kubernetes node, so HasPrefix("k3d-") wrongly skipped every
		// kind node — leaving the manual PV's stale (divergent) MySQL data
		// at /var/lib/rancher/k3s/storage/... behind, so the reset never
		// reached a healthy baseline on kind/CI (#96).
		if !r.nodeIsLocalContainer(ctx, node.Name) {
			continue
		}
		cmd := exec.CommandContext(ctx, r.runtime, "exec", node.Name, "sh", "-c", "rm -rf "+strings.Join(r.nodeStorageWipePaths(sites), " "))
		if out, err := cmd.CombinedOutput(); err != nil {
			errs = append(errs, fmt.Errorf("%s exec %s: %w: %s", r.runtime, node.Name, err, strings.TrimSpace(string(out))))
		} else {
			wiped++
		}
	}
	if wiped == 0 && len(errs) == 0 {
		r.warn("node hostPath wipe matched no local container nodes; MySQL data may not have been cleared")
	}
	return errors.Join(errs...)
}

// nodeIsLocalContainer reports whether the Kubernetes node is backed by a
// local container the reset can exec into to wipe hostPath storage. k3d and
// kind both name the kubelet container exactly after the Kubernetes node, so
// a single container-inspect probe covers both. It returns false for
// non-container nodes (a minikube VM, or a real cloud node — though the
// context guard already restricts resets to local playground clusters).
func (r *resetter) nodeIsLocalContainer(ctx context.Context, node string) bool {
	if r.runtime == "" {
		return false
	}
	return exec.CommandContext(ctx, r.runtime, "container", "inspect", node).Run() == nil
}

// tolerateTaintsInLocalPathHelper makes the local-path helper pod tolerate
// the operator's db-readonly taints, as setup.sh does, for a cluster set up
// before it did (#294), and rolls a provisioner that has not loaded that
// template yet. It runs before the reset takes anything down, so a cluster
// it cannot change stops the reset before MySQL is wiped, and the helper
// pods that delete the old volumes on tainted nodes already tolerate it.
func (r *resetter) tolerateTaintsInLocalPathHelper(ctx context.Context, _ []v1beta1.SiteSpec) error {
	return r.forEachLocalPathProvisioner(ctx, func(ns string) error {
		digest, changed, err := r.k.EnsureLocalPathHelperToleratesTaints(ctx, ns)
		if errors.Is(err, pgkube.ErrHelperPodTemplateUnusable) {
			r.warn("%v; not changing it", err)
			return nil
		}
		if err != nil {
			return err
		}
		if changed {
			r.info("local-path helper pod in %s now tolerates every taint", ns)
		}
		dep, err := r.k.Kubernetes.AppsV1().Deployments(ns).Get(ctx, pgkube.LocalPathProvisionerDeployment, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if dep.Spec.Template.Annotations[pgkube.LocalPathHelperDigestAnnotation] == digest {
			return nil
		}
		return r.rollLocalPathProvisioner(ctx, ns, map[string]string{pgkube.LocalPathHelperDigestAnnotation: digest})
	})
}

// restartLocalPathProvisioner restarts the provisioner after the wipe, which
// resets its failure count, and waits until the restarted pods serve.
func (r *resetter) restartLocalPathProvisioner(ctx context.Context, _ []v1beta1.SiteSpec) error {
	return r.forEachLocalPathProvisioner(ctx, func(ns string) error {
		annotations := map[string]string{"kubectl.kubernetes.io/restartedAt": time.Now().UTC().Format(time.RFC3339Nano)}
		cm, err := r.k.Kubernetes.CoreV1().ConfigMaps(ns).Get(ctx, pgkube.LocalPathConfigMap, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if helperPod, ok := cm.Data[pgkube.LocalPathHelperPodKey]; ok {
			annotations[pgkube.LocalPathHelperDigestAnnotation] = pgkube.HelperPodDigest(helperPod)
		}
		return r.rollLocalPathProvisioner(ctx, ns, annotations)
	})
}

// forEachLocalPathProvisioner calls fn for each namespace that holds both a
// local-path-config and the provisioner Deployment. A ConfigMap of that name
// without a Deployment beside it is not the playground's provisioner.
func (r *resetter) forEachLocalPathProvisioner(ctx context.Context, fn func(ns string) error) error {
	namespaces, err := r.k.LocalPathProvisionerNamespaces(ctx)
	if err != nil {
		return err
	}
	if len(namespaces) == 0 {
		r.warn("%s not found; skipping", pgkube.LocalPathConfigMap)
		return nil
	}
	for _, ns := range namespaces {
		if _, err := r.k.Kubernetes.AppsV1().Deployments(ns).Get(ctx, pgkube.LocalPathProvisionerDeployment, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			r.warn("%s/%s not found; skipping %s/%s", ns, pgkube.LocalPathProvisionerDeployment, ns, pgkube.LocalPathConfigMap)
			continue
		} else if err != nil {
			return err
		}
		if err := fn(ns); err != nil {
			return err
		}
	}
	return nil
}

// rollLocalPathProvisioner sets annotations on the provisioner's pod
// template and waits until the rollout that starts has finished: an
// Available condition alone still describes the old pod, which keeps the
// template it read when it started.
func (r *resetter) rollLocalPathProvisioner(ctx context.Context, ns string, annotations map[string]string) error {
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{"template": map[string]any{"metadata": map[string]any{"annotations": annotations}}},
	})
	if err != nil {
		return err
	}
	dep, err := r.k.Kubernetes.AppsV1().Deployments(ns).Patch(ctx, pgkube.LocalPathProvisionerDeployment, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return err
	}
	return r.waitDeploymentRolledOut(ctx, ns, pgkube.LocalPathProvisionerDeployment, dep.Generation, 120*time.Second)
}

func (r *resetter) reapplyMysqlSecret(ctx context.Context, _ []v1beta1.SiteSpec) error {
	path := filepath.Join(r.repoRoot, "playground", "manifests", "mysql-secret.yaml")
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	secret := &corev1.Secret{}
	if err := yaml.Unmarshal(body, secret); err != nil {
		return err
	}
	prepareSecretForApply(secret, r.namespace)
	_, err = r.k.Kubernetes.CoreV1().Secrets(secret.Namespace).Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		current, getErr := r.k.Kubernetes.CoreV1().Secrets(secret.Namespace).Get(ctx, secret.Name, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		secret.ResourceVersion = current.ResourceVersion
		_, err = r.k.Kubernetes.CoreV1().Secrets(secret.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
	}
	return err
}

// mfgStatusFieldsToClear lists the MFG status fields a reset removes. The
// wipe pass clears everything, encryptionAtRest and pitrArchiveBindings
// included, because the data and keyrings encryptionAtRest describes are
// gone and the wipe also deletes the archive key snapshots the bindings
// name (deleteKeySnapshots). The normalization pass runs against a live,
// converged cluster: its encryptionAtRest records the escrow Secret each
// site's keyring is projected from, and dropping it would make the
// restarted operator treat encrypted sites as a fresh bootstrap; its
// archive bindings name the snapshots its pods mount. Restore damage,
// database fences and the reclone queue protect this dataset and survive
// only the live normalization pass.
// plannedFailoverHold must go with plannedFailover: a hold left behind is
// hydrated by the restarted operator and keeps emergency failover,
// bootstrap and DNS reconcile held on the fresh cluster. bootstrapFailure
// goes with the sites it describes: left behind, the restarted operator
// restores a clone failure of the reset cluster. topologyProblems
// attributes the conditions and sites the reset removes.
//
// fenceGate is split (an entry "a/b" removes /status/a/b). Both passes
// scale every MySQL pod down, so the fence gate's record of pods goes:
// lastPrimary names the last writable pod, and the restarted operator
// would take it as a suspect and a re-assert authority beside the cleared
// activeSite and lastFailover; unresolvedFenceFailures names pods that no
// longer exist, which no later proof of the same pod can lift, so each
// would block every emergency failover past its site. sidecarTiming is
// kept: the reconciler owns it, and it describes the sidecar templates the
// reset leaves running. Dropping it would re-initialise it with
// legacyPossible set, sending every failover after the reset down the
// labelled legacy path until the record settles again.
//
// TestMFGStatusFieldsToClear classifies every status field, and every
// fenceGate field, so a new one must be added here or to its kept list.
func mfgStatusFieldsToClear(keepEncryption bool) []string {
	fields := []string{"activeSite", "sites", "conditions", "topologyProblems", "bootstrapFailure", "lastFailover", "plannedFailover", "plannedFailoverHold", "updatePhase", "dragonfly", "fenceGate/lastPrimary", "fenceGate/unresolvedFenceFailures"}
	if !keepEncryption {
		fields = append(fields, "encryptionAtRest", "pitrArchiveBindings", "storage", "restoreDamage", "restoreOfflineFence", "restoreReclones")
	}
	return fields
}

// Key snapshots the operator makes (#203). They have no owner reference, so
// nothing else removes them from a reused playground.
const (
	keySnapshotSelector = "app.kubernetes.io/name in (mysql-pitr-key,mysql-dump-key)"
	keySnapshotAppLabel = "app.kubernetes.io/name"
	dumpKeySnapshotApp  = "mysql-dump-key"
)

// staleKeySnapshots selects the key snapshots a wipe deletes: every group
// archive key snapshot (the wipe also clears the bindings that name them),
// and every dump key whose MysqlBackup is gone. A dump key of a backup that
// still exists is kept: its artifact cleanup decrypts with it, and blocks
// with PassphraseSecretMissing without it. A MysqlStandbyCluster's archive
// key snapshots are kept too: the wipe does not touch the standby's
// bindings, which would turn KeyMaterialLost without them.
func staleKeySnapshots(secrets []corev1.Secret, liveBackups map[types.UID]bool) []corev1.Secret {
	var out []corev1.Secret
	for _, s := range secrets {
		if s.Labels[keySnapshotAppLabel] == dumpKeySnapshotApp && liveBackups[types.UID(s.Labels[v1beta1.MysqlBackupUIDLabel])] {
			continue
		}
		if s.Labels[v1beta1.StandbyClusterUIDLabel] != "" {
			continue
		}
		out = append(out, s)
	}
	return out
}

// deleteKeySnapshots is the wipe pass's key snapshot hygiene (IMPL-203
// Δ20). It runs with the operator down, right after clearMFGStatus has
// removed the bindings that named them; the order does not matter, since
// no operator runs to act on either half.
func (r *resetter) deleteKeySnapshots(ctx context.Context, _ []v1beta1.SiteSpec) error {
	secrets, err := r.k.Kubernetes.CoreV1().Secrets(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: keySnapshotSelector})
	if err != nil {
		return fmt.Errorf("list key snapshots: %w", err)
	}
	var backups v1beta1.MysqlBackupList
	if err := r.k.Controller.List(ctx, &backups, client.InNamespace(r.namespace)); err != nil {
		return fmt.Errorf("list MysqlBackups: %w", err)
	}
	live := map[types.UID]bool{}
	for i := range backups.Items {
		live[backups.Items[i].UID] = true
	}
	var errs []error
	for _, s := range staleKeySnapshots(secrets.Items, live) {
		uid := s.UID
		err := r.k.Kubernetes.CoreV1().Secrets(r.namespace).Delete(ctx, s.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete key snapshot %s: %w", s.Name, err))
			continue
		}
		r.info("deleted key snapshot %s", s.Name)
	}
	return errors.Join(errs...)
}

// clearMFGStatus is the wipe pass's status clear.
func (r *resetter) clearMFGStatus(ctx context.Context, _ []v1beta1.SiteSpec) error {
	return r.clearMFGStatusFields(ctx, mfgStatusFieldsToClear(false))
}

// clearMFGFailoverStatus is the normalization pass's status clear. It keeps
// encryptionAtRest; see mfgStatusFieldsToClear.
func (r *resetter) clearMFGFailoverStatus(ctx context.Context, _ []v1beta1.SiteSpec) error {
	return r.clearMFGStatusFields(ctx, mfgStatusFieldsToClear(true))
}

func (r *resetter) clearMFGStatusFields(ctx context.Context, names []string) error {
	mfg, err := r.k.GetMFGNamed(ctx, r.namespace, r.fg)
	if apierrors.IsNotFound(err) {
		r.warn("MFG %s not found; skipping status clear", r.fg)
		return nil
	}
	if err != nil {
		return err
	}
	if err := brcontroller.ClearFailoverState(ctx, r.k.Controller, types.NamespacedName{Namespace: r.namespace, Name: r.fg}); err != nil {
		return fmt.Errorf("clear out-of-band failover history: %w", err)
	}
	if err := brcontroller.ClearPlannedFailoverAnnotations(ctx, r.k.Controller, types.NamespacedName{Namespace: r.namespace, Name: r.fg}); err != nil {
		return fmt.Errorf("clear planned-failover annotations: %w", err)
	}
	// The request annotation too: status.plannedFailover goes below, and a
	// surviving request (a Deferred one keeps its annotation) would start a
	// new switchover on the reset cluster.
	if err := r.clearResetAnnotations(ctx, slices.Contains(names, "restoreDamage")); err != nil {
		return fmt.Errorf("clear reset annotations: %w", err)
	}
	status, err := json.Marshal(mfg.Status)
	if err != nil {
		return err
	}
	var fields map[string]any
	if err := json.Unmarshal(status, &fields); err != nil {
		return err
	}
	ops := statusRemoveOps(fields, names)
	if len(ops) == 0 {
		return nil
	}
	body, err := json.Marshal(ops)
	if err != nil {
		return err
	}
	target := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: r.fg, Namespace: r.namespace}}
	return r.k.Controller.Status().Patch(ctx, target, client.RawPatch(types.JSONPatchType, body))
}

// statusRemoveOps returns one JSON patch remove for each of paths present
// in status (the group's status as a JSON object). A path is a field name,
// or "parent/child" for a field of a nested object. An absent field gets
// no op: a remove of a missing path fails the whole patch (422).
func statusRemoveOps(status map[string]any, paths []string) []pgkube.JSONPatchOp {
	var ops []pgkube.JSONPatchOp
	for _, path := range paths {
		node := any(status)
		present := true
		for _, key := range strings.Split(path, "/") {
			obj, ok := node.(map[string]any)
			if !ok {
				present = false
				break
			}
			if node, ok = obj[key]; !ok {
				present = false
				break
			}
		}
		if present {
			ops = append(ops, pgkube.JSONPatchOp{Op: "remove", Path: "/status/" + path})
		}
	}
	return ops
}

// clearResetAnnotations deletes the unconsumed failover request. A data
// wipe also removes annotations that hold or refer to the previous dataset.
func (r *resetter) clearResetAnnotations(ctx context.Context, wipe bool) error {
	annotations := map[string]any{v1beta1.PlannedFailoverAnnotation: nil}
	if wipe {
		annotations[v1beta1.AwaitingPrimaryObservationAnnotation] = nil
		annotations[v1beta1.AcknowledgePrimaryObservationAnnotation] = nil
		annotations[v1beta1.RestoreAcceptDamagedAnnotation] = nil
		annotations[v1beta1.RestoreDamageAnnotation] = nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": annotations}})
	if err != nil {
		return err
	}
	target := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: r.fg, Namespace: r.namespace}}
	return r.k.Controller.Patch(ctx, target, client.RawPatch(types.MergePatchType, patch))
}

func (r *resetter) recreatePVCs(ctx context.Context, sites []v1beta1.SiteSpec) error {
	if err := r.scaleDeploymentIfExists(ctx, operatorDeployment, 1); err != nil {
		return err
	}
	if err := r.waitDeploymentAvailable(ctx, r.namespace, operatorDeployment, 90*time.Second); err != nil {
		r.warn("operator rollout did not become available while recreating PVCs: %v", err)
	}
	if err := r.waitPVCsPresent(ctx, sites, 90*time.Second); err != nil {
		return err
	}
	if err := r.scaleOperatorDown(ctx, sites); err != nil {
		return err
	}
	return nil
}

func (r *resetter) bindPVs(ctx context.Context, sites []v1beta1.SiteSpec) error {
	for _, site := range sites {
		node, err := r.siteNode(ctx, site.Name)
		if err != nil {
			return err
		}
		// Pre-create the manual PV's hostPath with world-writable perms so
		// MySQL can initialize a fresh data dir. Covers k3d and kind alike
		// (both back the node with a same-named local container); previously
		// gated to k3d-prefixed nodes, which silently skipped kind (#96).
		if r.nodeIsLocalContainer(ctx, node) {
			hostPath := fmt.Sprintf("/var/lib/rancher/k3s/storage/manual-%s", pgkube.MysqlPVCName(r.fg, site.Name))
			cmd := exec.CommandContext(ctx, r.runtime, "exec", node, "sh", "-c", "mkdir -p '"+hostPath+"' && chmod 0777 '"+hostPath+"'")
			if out, err := cmd.CombinedOutput(); err != nil {
				return fmt.Errorf("prepare hostPath on %s: %w: %s", node, err, strings.TrimSpace(string(out)))
			}
		}
		if err := r.createManualPV(ctx, site, node); err != nil {
			return err
		}
	}
	return r.waitPVCsBound(ctx, sites, 90*time.Second)
}

func (r *resetter) startMySQL(ctx context.Context, sites []v1beta1.SiteSpec) error {
	for _, site := range sites {
		if err := r.scaleDeploymentIfExists(ctx, pgkube.MysqlDeploymentName(r.fg, site.Name), 1); err != nil {
			return err
		}
	}
	return r.waitMysqlReady(ctx, sites, 5*time.Minute)
}

func (r *resetter) createReplicationUsers(ctx context.Context, sites []v1beta1.SiteSpec) error {
	creds, err := r.loadReplicationCredentials(ctx)
	if err != nil {
		return err
	}
	root := pgmysql.Credentials{RootUser: "root", RootPassword: creds.rootPassword}
	for _, site := range sites {
		c, err := pgmysql.Open(ctx, r.k, r.namespace, r.fg, site.Name, root)
		if err != nil {
			return err
		}
		if err := r.createReplicationUser(ctx, c.DB, creds.replUser, creds.replPassword); err != nil {
			_ = c.Close()
			return fmt.Errorf("site %s: %w", site.Name, err)
		}
		_ = c.Close()
	}
	return nil
}

func (r *resetter) startOperator(ctx context.Context, _ []v1beta1.SiteSpec) error {
	if err := r.clearReadOnlyTaints(ctx); err != nil {
		return err
	}
	if err := r.scaleDeploymentIfExists(ctx, operatorDeployment, 1); err != nil {
		return err
	}
	return r.waitDeploymentAvailable(ctx, r.namespace, operatorDeployment, 2*time.Minute)
}

func (r *resetter) waitBaseline(ctx context.Context, sites []v1beta1.SiteSpec) error {
	deadline := time.Now().Add(4 * time.Minute)
	var last error
	var healthySince time.Time
	for time.Now().Before(deadline) {
		if err := scenarios.CheckBaseline(ctx, r.k, r.namespace, r.fg); err == nil {
			if err := r.mysqlDeploymentsStable(ctx, sites); err != nil {
				last = err
				healthySince = time.Time{}
			} else if healthySince.IsZero() {
				healthySince = time.Now()
				last = fmt.Errorf("baseline healthy; waiting %s for stability", resetBaselineStableDuration)
			} else if time.Since(healthySince) >= resetBaselineStableDuration {
				mfg, _ := r.k.GetMFGNamed(ctx, r.namespace, r.fg)
				if mfg != nil {
					r.info("baseline ok: activeSite=%s", mfg.Status.ActiveSite)
				}
				return nil
			} else {
				last = fmt.Errorf("baseline healthy for %s/%s", time.Since(healthySince).Round(time.Second), resetBaselineStableDuration)
			}
		} else {
			last = err
			healthySince = time.Time{}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("timed out waiting for healthy baseline: %w", last)
}

func (r *resetter) mysqlDeploymentsStable(ctx context.Context, sites []v1beta1.SiteSpec) error {
	for _, site := range sites {
		name := pgkube.MysqlDeploymentName(r.fg, site.Name)
		dep, err := r.k.Kubernetes.AppsV1().Deployments(r.namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get deployment %s: %w", name, err)
		}
		if dep.Status.ObservedGeneration < dep.Generation {
			return fmt.Errorf("deployment %s has unapplied generation observed=%d want=%d", name, dep.Status.ObservedGeneration, dep.Generation)
		}
		want := desiredReplicas(dep)
		if dep.Status.UpdatedReplicas < want || dep.Status.AvailableReplicas < want {
			return fmt.Errorf("deployment %s not settled: %s", name, deploymentSummary(dep))
		}
	}
	return nil
}

func (r *resetter) scaleDeploymentIfExists(ctx context.Context, name string, replicas int32) error {
	_, err := r.k.Kubernetes.AppsV1().Deployments(r.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		r.warn("deployment %s not found; skipping scale", name)
		return nil
	}
	if err != nil {
		return err
	}
	return r.k.ScaleDeployment(ctx, r.namespace, name, replicas)
}

func (r *resetter) waitDeploymentAvailable(ctx context.Context, namespace, name string, timeout time.Duration) error {
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		dep, err := r.k.Kubernetes.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, "get deployment failed: " + err.Error(), nil
		}
		return deploymentAvailable(dep), deploymentSummary(dep), nil
	})
}

// waitDeploymentRolledOut waits until the Deployment's rollout of generation
// has finished, by the rule `kubectl rollout status` applies: the controller
// has observed the generation, every replica is updated and available, and
// no old replica is left.
func (r *resetter) waitDeploymentRolledOut(ctx context.Context, namespace, name string, generation int64, timeout time.Duration) error {
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		dep, err := r.k.Kubernetes.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, "get deployment failed: " + err.Error(), nil
		}
		return deploymentRolledOut(dep, generation), fmt.Sprintf("generation=%d observed=%d replicas=%d %s", generation, dep.Status.ObservedGeneration, dep.Status.Replicas, deploymentSummary(dep)), nil
	})
}

func deploymentRolledOut(dep *appsv1.Deployment, generation int64) bool {
	status := dep.Status
	return status.ObservedGeneration >= generation &&
		status.UpdatedReplicas >= desiredReplicas(dep) &&
		status.Replicas <= status.UpdatedReplicas &&
		status.AvailableReplicas >= status.UpdatedReplicas
}

func deploymentAvailable(dep *appsv1.Deployment) bool {
	for _, cond := range dep.Status.Conditions {
		if cond.Type == appsv1.DeploymentAvailable && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return dep.Status.AvailableReplicas >= desiredReplicas(dep)
}

func desiredReplicas(dep *appsv1.Deployment) int32 {
	if dep.Spec.Replicas == nil {
		return 1
	}
	return *dep.Spec.Replicas
}

func deploymentSummary(dep *appsv1.Deployment) string {
	return fmt.Sprintf("desired=%d available=%d updated=%d", desiredReplicas(dep), dep.Status.AvailableReplicas, dep.Status.UpdatedReplicas)
}

func (r *resetter) waitPodsGone(ctx context.Context, selector string, timeout time.Duration) error {
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		pods, err := r.k.Kubernetes.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return false, "list pods failed: " + err.Error(), nil
		}
		return len(pods.Items) == 0, fmt.Sprintf("%d pods remain", len(pods.Items)), nil
	})
}

func (r *resetter) waitNamedPVCsGone(ctx context.Context, names map[string]struct{}, timeout time.Duration) error {
	if len(names) == 0 {
		return nil
	}
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		var remain []string
		for name := range names {
			if _, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Get(ctx, name, metav1.GetOptions{}); err == nil {
				remain = append(remain, name)
			} else if !apierrors.IsNotFound(err) {
				return false, "get pvc failed: " + err.Error(), nil
			}
		}
		return len(remain) == 0, fmt.Sprintf("PVCs remain=%v", remain), nil
	})
}

func (r *resetter) waitNamedPVsGone(ctx context.Context, names map[string]struct{}, timeout time.Duration) error {
	if len(names) == 0 {
		return nil
	}
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		var remain []string
		for name := range names {
			if _, err := r.k.Kubernetes.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{}); err == nil {
				remain = append(remain, name)
			} else if !apierrors.IsNotFound(err) {
				return false, "get pv failed: " + err.Error(), nil
			}
		}
		return len(remain) == 0, fmt.Sprintf("PVs remain=%v", remain), nil
	})
}

func (r *resetter) waitPVCsPresent(ctx context.Context, sites []v1beta1.SiteSpec, timeout time.Duration) error {
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		missing := r.missingPVCs(ctx, sites, false)
		return len(missing) == 0, fmt.Sprintf("missing=%v", missing), nil
	})
}

func (r *resetter) waitPVCsBound(ctx context.Context, sites []v1beta1.SiteSpec, timeout time.Duration) error {
	return pollUntil(ctx, timeout, time.Second, func(ctx context.Context) (bool, string, error) {
		missing := r.missingPVCs(ctx, sites, true)
		return len(missing) == 0, fmt.Sprintf("notBound=%v", missing), nil
	})
}

func (r *resetter) missingPVCs(ctx context.Context, sites []v1beta1.SiteSpec, requireBound bool) []string {
	var missing []string
	for _, site := range sites {
		name := pgkube.MysqlPVCName(r.fg, site.Name)
		pvc, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			missing = append(missing, name+":missing")
			continue
		}
		if requireBound && pvc.Status.Phase != corev1.ClaimBound {
			missing = append(missing, name+":"+string(pvc.Status.Phase))
		}
	}
	return missing
}

func (r *resetter) waitMysqlReady(ctx context.Context, sites []v1beta1.SiteSpec, timeout time.Duration) error {
	want := len(sites)
	return pollUntil(ctx, timeout, 2*time.Second, func(ctx context.Context) (bool, string, error) {
		_ = r.clearReadOnlyTaints(ctx)
		pods, err := r.k.Kubernetes.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: mysqlSelector})
		if err != nil {
			return false, "list pods failed: " + err.Error(), nil
		}
		ready := 0
		var states []string
		for _, pod := range pods.Items {
			if podReady(&pod) {
				ready++
			}
			states = append(states, fmt.Sprintf("%s=%s/%v", pod.Name, pod.Status.Phase, podReady(&pod)))
		}
		return ready >= want, fmt.Sprintf("ready=%d/%d states=%v", ready, want, states), nil
	})
}

func podReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if !cs.Ready {
			return false
		}
	}
	return true
}

func (r *resetter) siteNode(ctx context.Context, site string) (string, error) {
	nodes, err := r.k.Kubernetes.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: "bloodraven.shipstream.io/site.playground=" + site})
	if err != nil {
		return "", err
	}
	if len(nodes.Items) == 0 {
		return "", fmt.Errorf("no node has bloodraven.shipstream.io/site.playground=%s", site)
	}
	return nodes.Items[0].Name, nil
}

func (r *resetter) createManualPV(ctx context.Context, site v1beta1.SiteSpec, node string) error {
	pvcName := pgkube.MysqlPVCName(r.fg, site.Name)
	pvName := "manual-" + pvcName
	if err := r.k.Kubernetes.CoreV1().PersistentVolumes().Delete(ctx, pvName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	capacity, err := site.Storage.Size.Quantity()
	if err != nil || capacity.IsZero() {
		capacity = apiresource.MustParse("1Gi")
	}
	storageClass := site.Storage.StorageClassName
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: capacity},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			StorageClassName:              storageClass,
			VolumeMode:                    ptr(corev1.PersistentVolumeFilesystem),
			ClaimRef:                      &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: r.namespace, Name: pvcName},
			PersistentVolumeSource: corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: fmt.Sprintf("/var/lib/rancher/k3s/storage/%s", pvName),
				Type: ptr(corev1.HostPathDirectoryOrCreate),
			}},
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key:      "kubernetes.io/hostname",
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{node},
			}}}}}},
		},
	}
	_, err = r.k.Kubernetes.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{})
	return err
}

func (r *resetter) clearReadOnlyTaints(ctx context.Context) error {
	readonlyTaintKey := v1beta1.ReadOnlyTaintKey(r.namespace, r.fg)
	nodes, err := r.k.ListNodes(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, node := range nodes.Items {
		if err := r.k.RemoveNodeTaint(ctx, node.Name, readonlyTaintKey); err != nil {
			errs = append(errs, fmt.Errorf("remove taint %s from %s: %w", readonlyTaintKey, node.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *resetter) loadReplicationCredentials(ctx context.Context) (struct{ rootPassword, replUser, replPassword string }, error) {
	secret, err := r.k.Kubernetes.CoreV1().Secrets(r.namespace).Get(ctx, "mysql-credentials", metav1.GetOptions{})
	if err != nil {
		return struct{ rootPassword, replUser, replPassword string }{}, err
	}
	creds := struct{ rootPassword, replUser, replPassword string }{
		rootPassword: string(secret.Data["MYSQL_ROOT_PASSWORD"]),
		replUser:     string(secret.Data["MYSQL_REPLICATION_USER"]),
		replPassword: string(secret.Data["MYSQL_REPLICATION_PASSWORD"]),
	}
	if creds.rootPassword == "" || creds.replUser == "" || creds.replPassword == "" {
		return creds, fmt.Errorf("mysql-credentials missing root or replication keys")
	}
	return creds, nil
}

// createReplicationUser creates the replication user on one site with
// sql_log_bin=0. Binlogged, the statements would give the site a local GTID
// no other site has, which the operator's replica GTID audit reports as
// divergence (and which blocks ordered updates). The multi-statement Exec
// runs on one connection, so the session setting covers every statement.
func (r *resetter) createReplicationUser(ctx context.Context, db *sql.DB, replUser, replPassword string) error {
	stmt := fmt.Sprintf("SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF; SET SESSION sql_log_bin=0; CREATE USER IF NOT EXISTS '%s'@'%%' IDENTIFIED BY '%s'; GRANT REPLICATION SLAVE, REPLICATION CLIENT, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO '%s'@'%%'; FLUSH PRIVILEGES; SET SESSION sql_log_bin=1;",
		escapeSQLString(replUser), escapeSQLString(replPassword), escapeSQLString(replUser))
	return retryResetStartupFence(ctx, func() error {
		_, err := db.ExecContext(ctx, stmt)
		return err
	})
}

// The sidecar's one-time startup fence can land between the reset's
// SET GLOBAL and CREATE USER or GRANT. Only during fresh playground setup,
// with the operator stopped, retry the whole idempotent batch once so
// sql_log_bin is disabled on whichever connection executes the retry.
func retryResetStartupFence(ctx context.Context, run func() error) error {
	err := run()
	var serverErr *mysqldriver.MySQLError
	if !errors.As(err, &serverErr) || serverErr.Number != 1290 || !strings.Contains(serverErr.Message, "--super-read-only") {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return run()
}

func escapeSQLString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `''`)
}

func (r *resetter) patchPVCFinalizers(ctx context.Context, name string, finalizers []string) error {
	body, _ := json.Marshal(map[string]any{"metadata": map[string]any{"finalizers": finalizers}})
	_, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

func (r *resetter) patchPVFinalizers(ctx context.Context, name string, finalizers []string) error {
	body, _ := json.Marshal(map[string]any{"metadata": map[string]any{"finalizers": finalizers}})
	_, err := r.k.Kubernetes.CoreV1().PersistentVolumes().Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

func (r *resetter) forceDeleteStuckPVCs(ctx context.Context, names map[string]struct{}) error {
	var errs []error
	for name := range names {
		pvc, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("get pvc %s: %w", name, err))
			continue
		}
		if !stuckWithFinalizers(pvc.ObjectMeta) {
			continue
		}
		if err := r.patchPVCFinalizers(ctx, name, nil); err != nil {
			errs = append(errs, fmt.Errorf("patch pvc %s finalizers: %w", name, err))
			continue
		}
		if err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete pvc %s after finalizer patch: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *resetter) forceDeleteStuckPVs(ctx context.Context, names map[string]struct{}) error {
	var errs []error
	for name := range names {
		pv, err := r.k.Kubernetes.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("get pv %s: %w", name, err))
			continue
		}
		if !stuckWithFinalizers(pv.ObjectMeta) {
			continue
		}
		if err := r.patchPVFinalizers(ctx, name, nil); err != nil {
			errs = append(errs, fmt.Errorf("patch pv %s finalizers: %w", name, err))
			continue
		}
		if err := r.k.Kubernetes.CoreV1().PersistentVolumes().Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete pv %s after finalizer patch: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *resetter) nodeStorageWipePaths(sites []v1beta1.SiteSpec) []string {
	paths := make([]string, 0, len(sites))
	for _, site := range sites {
		path := "/var/lib/rancher/k3s/storage/manual-" + pgkube.MysqlPVCName(r.fg, site.Name)
		paths = append(paths, shellQuote(path))
	}
	return paths
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func pvcNameSet(pvcs []corev1.PersistentVolumeClaim) map[string]struct{} {
	names := make(map[string]struct{}, len(pvcs))
	for i := range pvcs {
		names[pvcs[i].Name] = struct{}{}
	}
	return names
}

func pvClaimOwnedBy(pv *corev1.PersistentVolume, namespace string, pvcNames map[string]struct{}) bool {
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != namespace {
		return false
	}
	_, ok := pvcNames[pv.Spec.ClaimRef.Name]
	return ok
}

func stuckWithFinalizers(meta metav1.ObjectMeta) bool {
	return meta.DeletionTimestamp != nil && len(meta.Finalizers) > 0
}

func prepareSecretForApply(secret *corev1.Secret, namespace string) {
	secret.Namespace = namespace
	secret.ResourceVersion = ""
	secret.UID = ""
	secret.ManagedFields = nil
}

func (r *resetter) persistFailure(ctx context.Context, failure error) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	dir := filepath.Join(r.resultsDir, "reset-"+time.Now().UTC().Format("20060102T150405Z"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	write := func(name string, body []byte) {
		_ = os.WriteFile(filepath.Join(dir, name), body, 0o644)
	}
	write("failure.txt", []byte(failure.Error()+"\n"))
	if mfg, err := r.k.GetMFGNamed(ctx, r.namespace, r.fg); err == nil {
		if body, err := yaml.Marshal(mfg); err == nil {
			write("cluster.yaml", body)
		}
	}
	if pods, err := r.k.Kubernetes.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{}); err == nil {
		if body, err := yaml.Marshal(pods); err == nil {
			write("pods.yaml", body)
		}
	}
	if pvcs, err := r.k.Kubernetes.CoreV1().PersistentVolumeClaims(r.namespace).List(ctx, metav1.ListOptions{}); err == nil {
		if body, err := yaml.Marshal(pvcs); err == nil {
			write("pvcs.yaml", body)
		}
	}
	if pvs, err := r.k.Kubernetes.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{}); err == nil {
		if body, err := yaml.Marshal(pvs); err == nil {
			write("pvs.yaml", body)
		}
	}
	if nodes, err := r.k.Kubernetes.CoreV1().Nodes().List(ctx, metav1.ListOptions{}); err == nil {
		if body, err := yaml.Marshal(nodes); err == nil {
			write("nodes.yaml", body)
		}
	}
	if events, err := r.k.RecentEvents(ctx, r.namespace, 200); err == nil {
		if body, err := yaml.Marshal(events); err == nil {
			write("events.yaml", body)
		}
	}
	r.info("forensics written to %s", dir)
	return nil
}

func pollUntil(ctx context.Context, timeout, interval time.Duration, fn func(context.Context) (bool, string, error)) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	var last string
	for {
		done, msg, err := fn(ctx)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		last = msg
		select {
		case <-ctx.Done():
			return fmt.Errorf("context done while waiting: %w (last: %s)", ctx.Err(), last)
		case <-deadline.C:
			return fmt.Errorf("timed out after %s (last: %s)", timeout, last)
		case <-tick.C:
		}
	}
}

func ptr[T any](v T) *T { return &v }

func containerRuntime() string {
	if v := strings.TrimSpace(os.Getenv("BLOODRAVEN_CONTAINER_RUNTIME")); v != "" {
		return v
	}
	if _, err := exec.LookPath("docker"); err == nil {
		return "docker"
	}
	if _, err := exec.LookPath("podman"); err == nil {
		return "podman"
	}
	return ""
}

func (r *resetter) info(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	fmt.Fprintln(os.Stderr, "==> "+line)
	if r.logger != nil {
		r.logger.Info(line)
	}
}

func (r *resetter) warn(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	fmt.Fprintln(os.Stderr, "!! "+line)
	if r.logger != nil {
		r.logger.Warn(line)
	}
}
