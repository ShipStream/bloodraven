package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// renderedSiteDeployment renders site dc1's Deployment for fg.
func renderedSiteDeployment(t *testing.T, fg *v1beta1.MysqlFailoverGroup) *appsv1.Deployment {
	t.Helper()
	fg = fg.DeepCopy()
	r, c := newReconciler(fg)
	if err := r.reconcileDeployment(context.Background(), fg, fg.Spec.Sites[0], 101, fg.Spec.Image, testGroupPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	return siteDeployment(t, c, fg, fg.Spec.Sites[0].Name)
}

// The running render never reads as legacy drift against itself, for any
// shape of group: every container the operator renders is a built-in one,
// and the operator's own labels and annotations are left out.
func TestLegacyPodTemplateDrift_NoneAgainstTheRunningRender(t *testing.T) {
	tlsFG := newTestFG()
	tlsFG.Spec.TLS = &v1beta1.TLSSpec{SecretName: "mysql-tls"}
	withValues := newTestFG()
	grace := int64(90)
	withValues.Spec.TerminationGracePeriodSeconds = &grace
	withValues.Spec.PodLabels = map[string]string{"example.com/team": "db"}
	withValues.Spec.PodAnnotations = map[string]string{"example.com/note": "x"}
	withValues.Spec.ExtraContainers = []corev1.Container{{Name: "shipper", Image: "example.com/shipper:1"}}
	withValues.Spec.ExtraInitContainers = []corev1.Container{{Name: "prep", Image: "example.com/prep:1"}}
	withValues.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}, {Name: "mirror"}}
	withValues.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: 30 * time.Second}
	withValues.Spec.Sidecar.OperatorEndpoint = "bloodraven.ops.svc.cluster.local:8082"
	for name, fg := range map[string]*v1beta1.MysqlFailoverGroup{
		"plain":            specHashGoldenFG(false),
		"API defaults":     func() *v1beta1.MysqlFailoverGroup { fg := specHashGoldenFG(false); specHashAPIDefaults(fg); return fg }(),
		"encrypted":        specHashGoldenFG(true),
		"encrypted, unset": func() *v1beta1.MysqlFailoverGroup { fg := specHashGoldenFG(true); specHashAPIDefaults(fg); return fg }(),
		"tls":              tlsFG,
		"values set":       withValues,
	} {
		t.Run(name, func(t *testing.T) {
			d := renderedSiteDeployment(t, fg)
			// kubectl rollout restart stamps the template; that is no drift.
			d.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] = "2026-12-01T00:00:00Z"
			if got := legacyPodTemplateDrift(fg, fg.Spec.Sites[0], d); got != "" {
				t.Fatalf("legacy drift %q against the running render", got)
			}
		})
	}
}

// A value an operator before #315 rendered, then removed from the spec (or
// set back to its default), leaves a Deployment whose hash matches the
// desired one. The comparison finds each of them.
func TestLegacyPodTemplateDrift_FindsAValueRemovedFromTheSpec(t *testing.T) {
	on, off := true, false
	cases := []struct {
		name      string
		encrypted bool
		set       func(*v1beta1.MysqlFailoverGroup)
		want      string
	}{
		{name: "podLabels", want: "podLabels", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodLabels = map[string]string{"example.com/team": "db"}
		}},
		{name: "podAnnotations", want: "podAnnotations", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.PodAnnotations = map[string]string{"example.com/note": "x"}
		}},
		{name: "terminationGracePeriodSeconds", want: "terminationGracePeriodSeconds", set: func(fg *v1beta1.MysqlFailoverGroup) {
			grace := int64(120)
			fg.Spec.TerminationGracePeriodSeconds = &grace
		}},
		{name: "extraContainers", want: "extraContainers", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraContainers = []corev1.Container{{Name: "shipper", Image: "example.com/shipper:1"}}
		}},
		{name: "extraInitContainers", want: "extraInitContainers", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.ExtraInitContainers = []corev1.Container{{Name: "prep", Image: "example.com/prep:1"}}
		}},
		{name: "sidecar.leaseTimeout", want: "sidecar.leaseTimeout", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: 30 * time.Second}
		}},
		{name: "sidecar.peerCheckInterval", want: "sidecar.peerCheckInterval", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.PeerCheckInterval = &metav1.Duration{Duration: 2 * time.Second}
		}},
		{name: "sidecar.operatorEndpoint", want: "sidecar.operatorEndpoint", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sidecar.OperatorEndpoint = "bloodraven.ops.svc.cluster.local:8082"
		}},
		{name: "coverage.systemTablespace", encrypted: true, want: "encryptionAtRest.coverage.systemTablespace", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.EncryptionAtRest.Coverage = &v1beta1.EncryptionCoverageSpec{SystemTablespace: &off}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desired := specHashGoldenFG(tc.encrypted)
			specHashAPIDefaults(desired)
			if tc.encrypted {
				desired.Spec.EncryptionAtRest.Coverage = &v1beta1.EncryptionCoverageSpec{SystemTablespace: &on}
			}
			old := desired.DeepCopy()
			tc.set(old)
			live := renderedSiteDeployment(t, old)
			if got := legacyPodTemplateDrift(desired, desired.Spec.Sites[0], live); got != tc.want {
				t.Fatalf("legacy drift = %q, want %q", got, tc.want)
			}
		})
	}
}

// legacyAge makes fg's site Deployments look as an operator before #315
// left them: no renderer annotation, and the spec hash the running render
// computes for the group as it is now, which that operator computed too
// because it did not hash the #315 inputs.
func legacyAge(t *testing.T, r *MysqlFailoverGroupReconciler, c client.Client, fg *v1beta1.MysqlFailoverGroup) {
	t.Helper()
	fresh := freshGroup(t, c, fg)
	for _, site := range fresh.Spec.Sites {
		hash, err := r.siteSpecHash(context.Background(), fresh, site, testPITRRender(fresh))
		if err != nil {
			t.Fatal(err)
		}
		ageSiteDeployment(t, c, fresh, site.Name, hash)
	}
}

func ageSiteDeployment(t *testing.T, c client.Client, fg *v1beta1.MysqlFailoverGroup, site, hash string) {
	t.Helper()
	d := siteDeployment(t, c, fg, site)
	delete(d.Annotations, v1beta1.RenderedByAnnotation)
	d.Annotations[v1beta1.SpecHashAnnotation] = hash
	d.Spec.Template.Annotations[v1beta1.SpecHashAnnotation] = hash
	if err := c.Update(context.Background(), d); err != nil {
		t.Fatalf("age deployment %s: %v", d.Name, err)
	}
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if err := c.Status().Update(context.Background(), d); err != nil {
		t.Fatalf("age deployment %s status: %v", d.Name, err)
	}
}

// #315 review: an annotation an operator before #315 rendered and that was
// removed from the spec before the upgrade hashes like a group that never
// had it. Under OrderedUpdate with pacing the sites are still pending (not
// restamped), held until the group is admitted, then drift, and the ordered
// write removes the annotation.
func TestLegacyTemplate_RemovedAnnotationRollsAfterUpgrade(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.Spec.PodAnnotations = map[string]string{"example.com/note": "x"}
	r, c := newReconciler(fg)
	rolloutReconcile(t, r, fg)

	edited := freshGroup(t, c, fg)
	edited.Spec.PodAnnotations = nil
	if err := c.Update(ctx, edited); err != nil {
		t.Fatal(err)
	}
	legacyAge(t, r, c, fg)

	r.RolloutPacing = true
	runner := rolloutRunner(c)
	rolloutReconcile(t, r, fg)
	for _, site := range []string{"dc1", "dc2"} {
		d := siteDeployment(t, c, fg, site)
		if !renderedByOther(d) {
			t.Fatalf("%s: restamped although its template still carries the removed annotation", site)
		}
		if d.Spec.Template.Annotations["example.com/note"] != "x" {
			t.Fatalf("%s: written before the group was admitted", site)
		}
	}
	if drift, held := driftView(t, runner, c, fg); len(drift) != 0 || !slices.Equal(held, []string{"dc1", "dc2"}) {
		t.Fatalf("drift = %v, held = %v; want both sites held", drift, held)
	}
	state, err := r.RolloutGroupState(ctx, c, freshGroup(t, c, fg))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(state.Pending, []string{rolloutMySQLWorkload("dc1"), rolloutMySQLWorkload("dc2")}) {
		t.Fatalf("pacer pending = %v, want both sites", state.Pending)
	}

	admitGroup(t, c, fg)
	if drift, _ := driftView(t, runner, c, fg); !slices.Equal(drift, []string{"dc1", "dc2"}) {
		t.Fatalf("admitted: drift = %v, want both sites", drift)
	}
	for _, site := range []string{"dc1", "dc2"} {
		if err := r.applySiteDeployment(ctx, client.ObjectKeyFromObject(fg), site); err != nil {
			t.Fatal(err)
		}
		if _, ok := siteDeployment(t, c, fg, site).Spec.Template.Annotations["example.com/note"]; ok {
			t.Fatalf("%s: the ordered write kept the removed annotation", site)
		}
	}
	if drift, held := driftView(t, runner, c, fg); len(drift) != 0 || len(held) != 0 {
		t.Fatalf("after the ordered update: drift = %v, held = %v", drift, held)
	}
}

// A group whose pods carry nothing stale is restamped on the upgrade and
// does not roll, with pacing and without.
func TestLegacyTemplate_UnchangedGroupDoesNotRoll(t *testing.T) {
	for _, pacing := range []bool{true, false} {
		fg := newTestFG()
		r, c := newReconciler(fg)
		rolloutReconcile(t, r, fg)
		legacyAge(t, r, c, fg)
		before := siteDeployment(t, c, fg, "dc1").Spec.Template

		r.RolloutPacing = pacing
		runner := rolloutRunner(c)
		runner.SetRolloutPacing(pacing)
		rolloutReconcile(t, r, fg)
		if drift, held := driftView(t, runner, c, fg); len(drift) != 0 || len(held) != 0 {
			t.Fatalf("pacing=%t: drift = %v, held = %v; want none", pacing, drift, held)
		}
		d := siteDeployment(t, c, fg, "dc1")
		if pacing && renderedByOther(d) {
			t.Fatal("pacing: the unchanged Deployment was not restamped")
		}
		if d.Spec.Template.Annotations[v1beta1.SpecHashAnnotation] != before.Annotations[v1beta1.SpecHashAnnotation] {
			t.Fatalf("pacing=%t: the template was rewritten", pacing)
		}
	}
}

// Pull Secrets patched onto the Deployments by hand or by a mutating
// webhook, on a group that leaves spec.imagePullSecrets unset, are no
// legacy drift: the upgrade restamps the Deployments and keeps the
// template, so the pods keep the only credentials they may pull with.
func TestLegacyTemplate_OutOfBandPullSecretsDoNotRoll(t *testing.T) {
	ctx := context.Background()
	for _, pacing := range []bool{true, false} {
		fg := newTestFG()
		r, c := newReconciler(fg)
		rolloutReconcile(t, r, fg)
		legacyAge(t, r, c, fg)
		for _, site := range []string{"dc1", "dc2"} {
			d := siteDeployment(t, c, fg, site)
			d.Spec.Template.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "hand-patched"}}
			if err := c.Update(ctx, d); err != nil {
				t.Fatal(err)
			}
		}

		r.RolloutPacing = pacing
		runner := rolloutRunner(c)
		runner.SetRolloutPacing(pacing)
		rolloutReconcile(t, r, fg)
		if drift, held := driftView(t, runner, c, fg); len(drift) != 0 || len(held) != 0 {
			t.Fatalf("pacing=%t: drift = %v, held = %v; want none", pacing, drift, held)
		}
		for _, site := range []string{"dc1", "dc2"} {
			d := siteDeployment(t, c, fg, site)
			if pacing && renderedByOther(d) {
				t.Fatalf("pacing: %s was not restamped", site)
			}
			if got := d.Spec.Template.Spec.ImagePullSecrets; len(got) != 1 || got[0].Name != "hand-patched" {
				t.Fatalf("pacing=%t: %s template was rewritten; imagePullSecrets = %v", pacing, site, got)
			}
		}
	}
}

// Without pacing the drift check alone finds the stale value.
func TestLegacyTemplate_RemovedExtraContainerIsDriftWithoutPacing(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.Spec.ExtraContainers = []corev1.Container{{Name: "shipper", Image: "example.com/shipper:1"}}
	r, c := newReconciler(fg)
	rolloutReconcile(t, r, fg)
	edited := freshGroup(t, c, fg)
	edited.Spec.ExtraContainers = nil
	if err := c.Update(ctx, edited); err != nil {
		t.Fatal(err)
	}
	legacyAge(t, r, c, fg)

	runner := &TopologyManagerRunner{client: c, apiReader: c, logger: testLogger()}
	tm := &TopologyManager{}
	runner.checkSpecDrift(ctx, freshGroup(t, c, fg), tm)
	if !slices.Equal(tm.specDriftSites, []string{"dc1", "dc2"}) {
		t.Fatalf("drift = %v, want both sites", tm.specDriftSites)
	}
	if err := r.applySiteDeployment(ctx, client.ObjectKeyFromObject(fg), "dc1"); err != nil {
		t.Fatal(err)
	}
	for _, ctr := range siteDeployment(t, c, fg, "dc1").Spec.Template.Spec.Containers {
		if ctr.Name == "shipper" {
			t.Fatal("the ordered write kept the removed extra container")
		}
	}
	tm = &TopologyManager{}
	runner.checkSpecDrift(ctx, freshGroup(t, c, fg), tm)
	if !slices.Equal(tm.specDriftSites, []string{"dc2"}) {
		t.Fatalf("drift after writing dc1 = %v, want dc2 only", tm.specDriftSites)
	}
}
