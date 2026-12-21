package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// specHashGoldenFG is a group whose hash does not depend on the operator's
// configured defaults: the sidecar image is pinned.
func specHashGoldenFG(encrypted bool) *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	if encrypted {
		fg = encTestFG()
	}
	fg.Spec.Sidecar.Image = "ghcr.io/shipstream/bloodraven-sidecar:v1.8.1"
	return fg
}

// specHashAPIDefaults fills in what the API server stores for a group that
// leaves the pod template inputs of #315 alone: the CRD defaults and empty
// collections. Its grace period is 60, the CRD default of the releases
// before render version v11, which every existing group stores; a group
// created since stores 600 (see the "new API default 600" case).
func specHashAPIDefaults(fg *v1beta1.MysqlFailoverGroup) {
	grace := int64(60)
	on := true
	fg.Spec.TerminationGracePeriodSeconds = &grace
	fg.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: 20 * time.Second}
	fg.Spec.Sidecar.PeerCheckInterval = &metav1.Duration{Duration: 5 * time.Second}
	fg.Spec.PodLabels = map[string]string{}
	fg.Spec.PodAnnotations = map[string]string{}
	fg.Spec.ExtraContainers = []corev1.Container{}
	fg.Spec.ExtraInitContainers = []corev1.Container{}
	fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{}
	if fg.Spec.EncryptionAtRest != nil {
		fg.Spec.EncryptionAtRest.Coverage = &v1beta1.EncryptionCoverageSpec{
			Tables: &on, PrivilegeCheck: &on, RedoLog: &on, UndoLog: &on, BinaryLog: &on, SystemTablespace: &on,
		}
	}
}

// #315: the pod template inputs added to the hash enter it only when set,
// so a group that leaves them alone keeps the hash it had before and does
// not roll on the upgrade that adds them. The golden values were computed
// by the hash before #315. Like the launcher's golden strings, they also
// move with any change that rolls every group (a render version, the
// launcher, the mysqld flags); updating them is the decision to roll the
// fleet. The current values are those of
// deployment-pod-render-v11-restart-cost (a bounded preStop fence, the
// mysql startup probe, the sidecar's metrics port and METRICS_ADDR, and a
// nil grace period rendered as 600), which ships with v10 (each sidecar
// gets a projected ServiceAccount token for its reports to the operator,
// and each pod its group's UID label, which the hash covers as groupUID)
// and, like it, rolls every group, those that pin spec.sidecar.image
// included (TestSpecHash_PinnedSidecarImageRollsForTheAuxToken).
func TestComputeSpecHash_UnsetPodTemplateInputsKeepTheHash(t *testing.T) {
	t.Setenv("BLOODRAVEN_DEFAULT_ESCROW_URL", "")
	cases := []struct {
		name      string
		encrypted bool
		mutate    func(*v1beta1.MysqlFailoverGroup)
		want      string
	}{
		{name: "unset", want: "dc619b662d446fc5"},
		{name: "API defaults", mutate: specHashAPIDefaults, want: "dc619b662d446fc5"},
		{name: "only keys the operator sets itself", want: "dc619b662d446fc5", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = map[string]string{labelAppName: "other", v1beta1.RoleLabel: "primary", v1beta1.HealthyLabel: "true",
				v1beta1.FailoverGroupUIDLabel: "forged"}
			fg.Spec.PodAnnotations = map[string]string{v1beta1.StorageRestartAnnotation: "dc1/1", v1beta1.SpecHashAnnotation: "x"}
		}},
		{name: "encrypted, unset", encrypted: true, want: "e60901aab58cf117"},
		{name: "encrypted, API defaults", encrypted: true, mutate: specHashAPIDefaults, want: "e60901aab58cf117"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fg := specHashGoldenFG(tc.encrypted)
			if tc.mutate != nil {
				tc.mutate(fg)
			}
			if got := ComputeSpecHash(fg, fg.Spec.Sites[0], "", testPITRRender(fg)); got != tc.want {
				t.Fatalf("hash = %s, want %s (the hash of an unset input)", got, tc.want)
			}
		})
	}

	// The CRD default is 600 now, but the hash leaves out the frozen 60
	// (hashNeutralTerminationGracePeriodSeconds): a group created since
	// stores 600 and hashes the line, and every existing group, which
	// stores 60, keeps its hash. Moving the neutral value to 600 would
	// instead move the hash of every existing group.
	t.Run("new API default 600", func(t *testing.T) {
		old, created := specHashGoldenFG(false), specHashGoldenFG(false)
		specHashAPIDefaults(old)
		specHashAPIDefaults(created)
		grace := int64(600)
		created.Spec.TerminationGracePeriodSeconds = &grace
		oldHash := ComputeSpecHash(old, old.Spec.Sites[0], "", testPITRRender(old))
		newHash := ComputeSpecHash(created, created.Spec.Sites[0], "", testPITRRender(created))
		if oldHash != "dc619b662d446fc5" {
			t.Fatalf("a group that stores 60 hashes %s, want the unset hash", oldHash)
		}
		if newHash == oldHash {
			t.Fatal("a group that stores 600 hashes like one that stores 60")
		}
	})
}

// #315: each pod template input the hash gained moves the hash when it
// changes, and the rendered template changes with it. Under OrderedUpdate
// an existing Deployment is written only when the hash moves. The table
// covers the #315 inputs; it does not prove that every input of the
// template is hashed (crd-reference.md lists those that are not).
func TestComputeSpecHash_CoversPodTemplateInputs(t *testing.T) {
	sidecar := corev1.Container{Name: "log-shipper", Image: "example.com/shipper:1", Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
	}}
	off := false
	cases := []struct {
		name      string
		encrypted bool
		base      func(*v1beta1.MysqlFailoverGroup)
		mutate    func(*v1beta1.MysqlFailoverGroup)
	}{
		{name: "podLabels added", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = map[string]string{"example.com/team": "db"}
		}},
		{name: "podLabels value changed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = map[string]string{"example.com/team": "db"}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels["example.com/team"] = "ops"
		}},
		{name: "podLabels removed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = map[string]string{"example.com/team": "db"}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = nil
		}},
		{name: "podAnnotations added", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations = map[string]string{"example.com/test": "one"}
		}},
		{name: "podAnnotations value changed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations = map[string]string{"example.com/test": "one"}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations["example.com/test"] = "two"
		}},
		{name: "podAnnotations key moved to podLabels", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations = map[string]string{"example.com/test": "one"}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations = nil
			fg.Spec.PodLabels = map[string]string{"example.com/test": "one"}
		}},
		{name: "terminationGracePeriodSeconds", base: specHashAPIDefaults, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			grace := int64(120)
			fg.Spec.TerminationGracePeriodSeconds = &grace
		}},
		{name: "extraContainers added", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraContainers = []corev1.Container{sidecar}
		}},
		{name: "extraContainers image changed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraContainers = []corev1.Container{sidecar}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraContainers[0].Image = "example.com/shipper:2"
		}},
		{name: "extraInitContainers added", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraInitContainers = []corev1.Container{sidecar}
		}},
		{name: "imagePullSecrets added", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
		}},
		{name: "imagePullSecrets renamed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ImagePullSecrets[0].Name = "registry-2"
		}},
		{name: "imagePullSecrets removed", base: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
		}, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ImagePullSecrets = nil
		}},
		{name: "sidecar.leaseTimeout", base: specHashAPIDefaults, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: 30 * time.Second}
		}},
		{name: "sidecar.peerCheckInterval", base: specHashAPIDefaults, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.PeerCheckInterval = &metav1.Duration{Duration: 2 * time.Second}
		}},
		{name: "sidecar.operatorEndpoint", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.OperatorEndpoint = "bloodraven.ops.svc.cluster.local:8082"
		}},
		{name: "encryption coverage.systemTablespace off", encrypted: true, mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.EncryptionAtRest.Coverage = &v1beta1.EncryptionCoverageSpec{SystemTablespace: &off}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := specHashGoldenFG(tc.encrypted)
			if tc.base != nil {
				tc.base(before)
			}
			after := before.DeepCopy()
			tc.mutate(after)
			site := before.Spec.Sites[0]
			if ComputeSpecHash(before, site, "", testPITRRender(before)) == ComputeSpecHash(after, site, "", testPITRRender(after)) {
				t.Fatal("the change left the spec hash unchanged")
			}
			if equality.Semantic.DeepEqual(renderedPodTemplate(t, before), renderedPodTemplate(t, after)) {
				t.Fatal("the change does not reach the pod template; it does not belong in the hash")
			}
		})
	}
}

// spec.imagePullSecrets reach the site pod sorted by name, a group without
// them renders no pull Secrets (not an empty list), as before the field
// existed, and spec.backup.imagePullSecrets never reach the site pod.
func TestRenderedPodTemplate_ImagePullSecrets(t *testing.T) {
	fg := specHashGoldenFG(false)
	fg.Spec.Backup = &v1beta1.BackupSpec{ImagePullSecrets: []corev1.LocalObjectReference{{Name: "backup-registry"}}}
	if got := renderedPodTemplate(t, fg).Spec.ImagePullSecrets; got != nil {
		t.Fatalf("unset: imagePullSecrets = %v, want nil", got)
	}
	fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{}
	if got := renderedPodTemplate(t, fg).Spec.ImagePullSecrets; got != nil {
		t.Fatalf("empty: imagePullSecrets = %v, want nil", got)
	}
	fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}, {Name: "mirror"}}
	want := []corev1.LocalObjectReference{{Name: "mirror"}, {Name: "registry"}}
	tpl := renderedPodTemplate(t, fg)
	if !equality.Semantic.DeepEqual(tpl.Spec.ImagePullSecrets, want) {
		t.Fatalf("imagePullSecrets = %v, want %v", tpl.Spec.ImagePullSecrets, want)
	}
	if fg.Spec.ImagePullSecrets[0].Name != "registry" {
		t.Fatal("rendering sorted the spec in place")
	}
}

// The list is a list-map keyed by name, so a reorder alone changes
// neither the template nor the hash and does not roll the sites.
func TestComputeSpecHash_ImagePullSecretsOrderIsIgnored(t *testing.T) {
	fg := specHashGoldenFG(false)
	fg.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}, {Name: "mirror"}}
	reordered := fg.DeepCopy()
	reordered.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "mirror"}, {Name: "registry"}}
	site := fg.Spec.Sites[0]
	if ComputeSpecHash(fg, site, "", testPITRRender(fg)) != ComputeSpecHash(reordered, site, "", testPITRRender(reordered)) {
		t.Fatal("a reorder moved the hash")
	}
	if !equality.Semantic.DeepEqual(renderedPodTemplate(t, fg), renderedPodTemplate(t, reordered)) {
		t.Fatal("a reorder changed the template")
	}
}

// Map order never moves the hash.
func TestComputeSpecHash_PodTemplateMapsAreHashedInKeyOrder(t *testing.T) {
	fg := specHashGoldenFG(false)
	fg.Spec.PodLabels = map[string]string{}
	fg.Spec.PodAnnotations = map[string]string{}
	for _, k := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		fg.Spec.PodLabels["example.com/"+k] = k
		fg.Spec.PodAnnotations["example.com/"+k] = k
	}
	want := ComputeSpecHash(fg, fg.Spec.Sites[0], "", testPITRRender(fg))
	for i := 0; i < 50; i++ {
		if got := ComputeSpecHash(fg.DeepCopy(), fg.Spec.Sites[0], "", testPITRRender(fg)); got != want {
			t.Fatalf("hash %d = %s, want %s", i, got, want)
		}
	}
}

// renderedPodTemplate renders site dc1's Deployment for fg and returns its
// pod template without the spec-hash annotation.
func renderedPodTemplate(t *testing.T, fg *v1beta1.MysqlFailoverGroup) corev1.PodTemplateSpec {
	t.Helper()
	fg = fg.DeepCopy()
	r, c := newReconciler(fg)
	if err := r.reconcileDeployment(context.Background(), fg, fg.Spec.Sites[0], 101, fg.Spec.Image, testGroupPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	tpl := siteDeployment(t, c, fg, fg.Spec.Sites[0].Name).Spec.Template
	delete(tpl.Annotations, v1beta1.SpecHashAnnotation)
	return tpl
}

// #315, end to end under OrderedUpdate: a podAnnotations or podLabels
// change leaves the running Deployments alone in the group reconcile, is
// seen as drift on every site, and the ordered updater's write carries it.
func TestOrderedUpdate_RollsPodAnnotationAndLabelChanges(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	r, c := newReconciler(fg)
	reconcileOnce(t, r)

	fresh := freshGroup(t, c, fg)
	fresh.Spec.PodAnnotations = map[string]string{"example.com/test": "one"}
	fresh.Spec.PodLabels = map[string]string{"example.com/team": "db"}
	if err := c.Update(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	for _, site := range []string{"dc1", "dc2"} {
		tpl := siteDeployment(t, c, fg, site).Spec.Template
		if _, ok := tpl.Annotations["example.com/test"]; ok {
			t.Fatalf("%s: the group reconcile wrote the change outside the ordered update", site)
		}
	}

	runner := &TopologyManagerRunner{client: c, apiReader: c, logger: testLogger()}
	tm := &TopologyManager{}
	runner.checkSpecDrift(ctx, freshGroup(t, c, fg), tm)
	if got := strings.Join(tm.specDriftSites, ","); got != "dc1,dc2" {
		t.Fatalf("drift = %q, want dc1,dc2", got)
	}

	for _, site := range []string{"dc1", "dc2"} {
		if err := r.applySiteDeployment(ctx, client.ObjectKeyFromObject(fg), site); err != nil {
			t.Fatal(err)
		}
		tpl := siteDeployment(t, c, fg, site).Spec.Template
		if tpl.Annotations["example.com/test"] != "one" || tpl.Labels["example.com/team"] != "db" {
			t.Fatalf("%s: template after the ordered update: annotations %v, labels %v", site, tpl.Annotations, tpl.Labels)
		}
	}
	tm = &TopologyManager{}
	runner.checkSpecDrift(ctx, freshGroup(t, c, fg), tm)
	if len(tm.specDriftSites) != 0 {
		t.Fatalf("drift after the ordered update = %v, want none", tm.specDriftSites)
	}
}

// #315 under Recreate: the group reconcile writes every site's template on
// every pass, so the change is applied at once, as before.
func TestRecreate_AppliesPodAnnotationChangesAtOnce(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.Spec.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreate
	r, c := newReconciler(fg)
	reconcileOnce(t, r)
	before := siteDeployment(t, c, fg, "dc1").Spec.Template.Annotations[v1beta1.SpecHashAnnotation]

	fresh := freshGroup(t, c, fg)
	fresh.Spec.PodAnnotations = map[string]string{"example.com/test": "one"}
	if err := c.Update(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	for _, site := range []string{"dc1", "dc2"} {
		tpl := siteDeployment(t, c, fg, site).Spec.Template
		if tpl.Annotations["example.com/test"] != "one" {
			t.Fatalf("%s: annotations %v, want the change applied", site, tpl.Annotations)
		}
		if tpl.Annotations[v1beta1.SpecHashAnnotation] == before {
			t.Fatalf("%s: spec hash did not move", site)
		}
	}
}
