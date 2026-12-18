package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// renderedPodSpec renders site of a group with extra containers and
// returns the Deployment's pod spec.
func renderedPodSpec(t *testing.T, mutate func(*corev1.PodSpec)) *corev1.PodSpec {
	t.Helper()
	fg := newTestFG()
	fg.Spec.ExtraContainers = []corev1.Container{{Name: "log-shipper", Image: "example.com/shipper:1"}}
	fg.Spec.ExtraInitContainers = []corev1.Container{{Name: "warmup", Image: "example.com/warmup:1"}}
	r, c, _, _ := ceilingReconciler(t, false, fg)
	if err := renderSite(t, r, fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	var d appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, "dc1")}, &d); err != nil {
		t.Fatal(err)
	}
	spec := &d.Spec.Template.Spec
	if mutate != nil {
		mutate(spec)
	}
	return spec
}

// §1.3: the projected aux token (audience bloodraven-aux, 3600s) is
// mounted read-only into the sidecar container only, with the env var
// that names it. The mysql container, extra containers and init
// containers get no mount.
func TestRender_AuxTokenOnTheSidecarOnly(t *testing.T) {
	spec := renderedPodSpec(t, nil)
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == sidecar.AuxTokenVolumeName {
			vol = &spec.Volumes[i]
		}
	}
	if vol == nil || vol.Projected == nil || len(vol.Projected.Sources) != 1 || vol.Projected.Sources[0].ServiceAccountToken == nil {
		t.Fatalf("aux token volume %+v, want one projected ServiceAccount token", vol)
	}
	tok := vol.Projected.Sources[0].ServiceAccountToken
	if tok.Audience != sidecar.AuxAudience || tok.ExpirationSeconds == nil || *tok.ExpirationSeconds != sidecar.AuxTokenExpirationSeconds || tok.Path != "token" {
		t.Fatalf("token projection %+v, want audience %s, %ds, path token", tok, sidecar.AuxAudience, sidecar.AuxTokenExpirationSeconds)
	}
	// The file must be readable by the sidecar's uid. Left unset, kubelet
	// writes the token 0644, or 0600 owned by the containers' common
	// runAsUser (the sidecar's own), or 0640 to the pod's fsGroup (a
	// supplementary group of the sidecar): readable in every case. An
	// explicit mode would override the per-uid rule.
	if vol.Projected.DefaultMode != nil {
		t.Fatalf("defaultMode %o set: kubelet's rule that keeps the token readable by the sidecar's uid no longer applies", *vol.Projected.DefaultMode)
	}
	if !sidecarHasAuxToken(spec) {
		t.Fatal("sidecarHasAuxToken is false for the rendered template")
	}
	mounts := map[string]bool{}
	for _, c := range append(append([]corev1.Container{}, spec.Containers...), spec.InitContainers...) {
		for _, m := range c.VolumeMounts {
			if m.Name == sidecar.AuxTokenVolumeName {
				mounts[c.Name] = true
				if c.Name == sidecarContainerName && (!m.ReadOnly || m.MountPath != sidecar.AuxTokenMountPath) {
					t.Errorf("sidecar mount %+v, want read-only at %s", m, sidecar.AuxTokenMountPath)
				}
			}
		}
		for _, e := range c.Env {
			if e.Name == sidecar.AuxTokenFileEnv && c.Name != sidecarContainerName {
				t.Errorf("container %s has %s", c.Name, sidecar.AuxTokenFileEnv)
			}
			if e.Name == sidecar.AuxTokenFileEnv && e.Value != sidecar.DefaultAuxTokenFile {
				t.Errorf("%s=%q, want %q", sidecar.AuxTokenFileEnv, e.Value, sidecar.DefaultAuxTokenFile)
			}
		}
	}
	if len(mounts) != 1 || !mounts[sidecarContainerName] {
		t.Fatalf("containers mounting the aux token: %v, want the sidecar only", mounts)
	}
	for _, c := range spec.Containers {
		if c.Name != sidecarContainerName {
			continue
		}
		if c.SecurityContext == nil || c.SecurityContext.RunAsUser == nil {
			t.Fatal("sidecar has no runAsUser: the token file's owner rule is undefined")
		}
	}
}

// legacyEvidence clause (a) reads the projection off the pod: a pod whose
// sidecar lacks the mount, or whose volume is of another audience, or
// where only an extra container mounts it, has no aux token.
func TestSidecarHasAuxToken(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*corev1.PodSpec)
		want   bool
	}{
		{name: "rendered", want: true},
		{name: "no volume", mutate: func(s *corev1.PodSpec) { s.Volumes = nil }},
		{name: "another audience", mutate: func(s *corev1.PodSpec) {
			for i := range s.Volumes {
				if s.Volumes[i].Name == sidecar.AuxTokenVolumeName {
					s.Volumes[i].Projected.Sources[0].ServiceAccountToken.Audience = "vault"
				}
			}
		}},
		{name: "mounted by an extra container only", mutate: func(s *corev1.PodSpec) {
			for i := range s.Containers {
				c := &s.Containers[i]
				var keep []corev1.VolumeMount
				for _, m := range c.VolumeMounts {
					if m.Name != sidecar.AuxTokenVolumeName {
						keep = append(keep, m)
					}
				}
				c.VolumeMounts = keep
				if c.Name == "log-shipper" {
					c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: sidecar.AuxTokenVolumeName, MountPath: sidecar.AuxTokenMountPath})
				}
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sidecarHasAuxToken(renderedPodSpec(t, tc.mutate)); got != tc.want {
				t.Fatalf("sidecarHasAuxToken = %v, want %v", got, tc.want)
			}
		})
	}
}

// M4: v10 rolls groups that pin spec.sidecar.image too. The values are
// ComputeSpecHash of specHashGoldenFG under deployment-pod-render-v9 (the
// release before): a group that pinned the sidecar image would otherwise
// keep its pods, and with them sidecars that never send a token.
func TestSpecHash_PinnedSidecarImageRollsForTheAuxToken(t *testing.T) {
	t.Setenv("BLOODRAVEN_DEFAULT_ESCROW_URL", "")
	v9 := map[bool]string{false: "4e899de48332fe88", true: "ebb4675d3af320eb"}
	for _, encrypted := range []bool{false, true} {
		fg := specHashGoldenFG(encrypted)
		if fg.Spec.Sidecar.Image == "" {
			t.Fatal("the golden group no longer pins spec.sidecar.image")
		}
		if got := ComputeSpecHash(fg, fg.Spec.Sites[0], "", testPITRRender(fg)); got == v9[encrypted] {
			t.Fatalf("encrypted=%v: a group pinning spec.sidecar.image keeps its v9 hash %s and would not roll to the aux token", encrypted, got)
		}
	}
}

// The verifier (internal/auxauth) binds a report to the pod's ReplicaSet
// by the site Deployment's name and to its sidecar container by name: they
// must be the controller's.
func TestAuxauthNamesMatchTheRender(t *testing.T) {
	if got, want := auxauth.SiteDeploymentName("lion", "dc1"), resourceName("lion", "dc1"); got != want {
		t.Fatalf("auxauth.SiteDeploymentName = %q, the controller renders %q", got, want)
	}
	if auxauth.SidecarContainerName != sidecarContainerName {
		t.Fatalf("auxauth.SidecarContainerName = %q, the controller renders %q", auxauth.SidecarContainerName, sidecarContainerName)
	}
}

// review3 F7: every site pod carries its group's metadata.uid in
// FailoverGroupUIDLabel, which the report verifier requires to match the
// incarnation it answers for; spec.podLabels cannot set it, and it is not
// a selector key (the selector is immutable). The spec hash covers it, so
// a recreated group that finds the old incarnation's Deployment rewrites
// the label (OrderedUpdate writes a template only when the hash moves).
func TestRender_PodsCarryTheGroupIncarnation(t *testing.T) {
	fg := newTestFG()
	fg.UID = "mfg-render-1"
	fg.Spec.PodLabels = map[string]string{v1beta1.FailoverGroupUIDLabel: "forged", "team": "db"}
	r, c, _, _ := ceilingReconciler(t, false, fg)
	if err := renderSite(t, r, fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	var d appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, "dc1")}, &d); err != nil {
		t.Fatal(err)
	}
	if got := d.Spec.Template.Labels[v1beta1.FailoverGroupUIDLabel]; got != string(fg.UID) {
		t.Fatalf("pod template %s=%q, want the group's UID %q", v1beta1.FailoverGroupUIDLabel, got, fg.UID)
	}
	if d.Spec.Template.Labels["team"] != "db" {
		t.Fatalf("pod template labels %v lost the user's label", d.Spec.Template.Labels)
	}
	if _, ok := d.Spec.Selector.MatchLabels[v1beta1.FailoverGroupUIDLabel]; ok {
		t.Fatalf("selector %v carries the incarnation label: the selector is immutable", d.Spec.Selector.MatchLabels)
	}

	other := fg.DeepCopy()
	other.UID = "mfg-render-2"
	site := fg.Spec.Sites[0]
	if ComputeSpecHash(fg, site, "", testPITRRender(fg)) == ComputeSpecHash(other, site, "", testPITRRender(other)) {
		t.Fatal("the spec hash does not move with the group's UID: a recreated group would keep the old incarnation's label")
	}
}
