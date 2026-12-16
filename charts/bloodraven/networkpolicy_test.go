package bloodraven_test

import (
	"bytes"
	"encoding/json"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// renderedObjects renders the chart with values and returns the operator
// Deployment, its NetworkPolicies and its ClusterRole.
func renderedObjects(t *testing.T, values string) (appsv1.Deployment, []networkingv1.NetworkPolicy, rbacv1.ClusterRole, []byte) {
	t.Helper()
	cmd := exec.Command("helm", "template", "test", ".", "--namespace", "operator-system", "--values", "-")
	cmd.Stdin = strings.NewReader(values)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, out)
	}
	var deployment appsv1.Deployment
	var policies []networkingv1.NetworkPolicy
	var role rbacv1.ClusterRole
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		var meta struct{ Kind string }
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		switch meta.Kind {
		case "Deployment":
			if err := json.Unmarshal(raw, &deployment); err != nil {
				t.Fatal(err)
			}
		case "NetworkPolicy":
			var p networkingv1.NetworkPolicy
			if err := json.Unmarshal(raw, &p); err != nil {
				t.Fatal(err)
			}
			policies = append(policies, p)
		case "ClusterRole":
			if err := json.Unmarshal(raw, &role); err != nil {
				t.Fatal(err)
			}
		}
	}
	return deployment, policies, role, out
}

// ruleCovers reports whether rule admits TCP port.
func ruleCovers(rule networkingv1.NetworkPolicyIngressRule, port int32) bool {
	if len(rule.Ports) == 0 {
		return true
	}
	for _, p := range rule.Ports {
		if p.Port != nil && p.Port.IntVal == port && (p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP) {
			return true
		}
	}
	return false
}

// openTo reports whether any policy has a rule admitting port from any
// source (no from).
func openTo(policies []networkingv1.NetworkPolicy, port int32) bool {
	for _, p := range policies {
		for _, rule := range p.Spec.Ingress {
			if len(rule.From) == 0 && ruleCovers(rule, port) {
				return true
			}
		}
	}
	return false
}

// reachableFromMySQLPods reports whether some rule admits port from the
// managed MySQL pods of every namespace.
func reachableFromMySQLPods(policies []networkingv1.NetworkPolicy, port int32) bool {
	for _, p := range policies {
		for _, rule := range p.Spec.Ingress {
			if !ruleCovers(rule, port) {
				continue
			}
			if len(rule.From) == 0 {
				return true
			}
			for _, peer := range rule.From {
				if peer.NamespaceSelector != nil && len(peer.NamespaceSelector.MatchLabels) == 0 && peer.PodSelector != nil &&
					peer.PodSelector.MatchLabels["app.kubernetes.io/name"] == "mysql" && peer.PodSelector.MatchLabels["app.kubernetes.io/managed-by"] == "bloodraven" {
					return true
				}
			}
		}
	}
	return false
}

// M8: the four combinations of the auxiliary and deployment API policies.
// While the auxiliary policy is on, no rule opens 8082 to every source;
// metrics and probes are always reachable; the TLS port's rules are those
// of the deployment API policy when it is on, and open otherwise.
func TestNetworkPolicyMatrix(t *testing.T) {
	requireHelm(t)
	const tls = 8443
	for _, tc := range []struct {
		name          string
		aux, deploy   bool
		wantPolicies  int
		wantAuxPolicy bool
	}{
		{name: "neither", wantPolicies: 0},
		{name: "deployment API policy only", deploy: true, wantPolicies: 1},
		{name: "auxiliary policy only", aux: true, wantPolicies: 1, wantAuxPolicy: true},
		{name: "both", aux: true, deploy: true, wantPolicies: 2, wantAuxPolicy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := "auxiliary:\n  escrowTLS:\n    enabled: true\n    existingSecret: test-tls\n"
			if tc.deploy {
				values += "  deployAPI:\n    enabled: true\n    networkPolicy:\n      enabled: true\n"
			}
			if tc.aux {
				values += "  networkPolicy:\n    enabled: true\n"
			}
			deployment, policies, _, _ := renderedObjects(t, values)
			if len(policies) != tc.wantPolicies {
				t.Fatalf("%d NetworkPolicies, want %d", len(policies), tc.wantPolicies)
			}
			hasAux := slices.ContainsFunc(policies, func(p networkingv1.NetworkPolicy) bool { return strings.HasSuffix(p.Name, "-auxiliary") })
			if hasAux != tc.wantAuxPolicy {
				t.Fatalf("auxiliary policy rendered = %v, want %v", hasAux, tc.wantAuxPolicy)
			}
			for _, p := range policies {
				if p.Namespace != deployment.Namespace || len(p.Spec.PodSelector.MatchLabels) == 0 {
					t.Fatalf("policy %s does not select this operator's pods", p.Name)
				}
				for k, v := range p.Spec.PodSelector.MatchLabels {
					if deployment.Spec.Selector.MatchLabels[k] != v {
						t.Fatalf("policy %s selects %v, not the operator's %v", p.Name, p.Spec.PodSelector.MatchLabels, deployment.Spec.Selector.MatchLabels)
					}
				}
			}
			if len(policies) == 0 {
				return
			}
			for _, port := range []int32{8080, 8081} {
				if !openTo(policies, port) {
					t.Errorf("port %d is not reachable", port)
				}
			}
			if tc.aux {
				if openTo(policies, 8082) {
					t.Error("a rule opens 8082 to every source while the auxiliary policy is on")
				}
				if !reachableFromMySQLPods(policies, 8082) {
					t.Error("the managed MySQL pods cannot reach 8082")
				}
			} else if !openTo(policies, 8082) {
				t.Error("8082 is restricted although the auxiliary policy is off")
			}
			if tc.deploy {
				if openTo(policies, tls) {
					t.Error("the TLS port is open to every source while the deployment API policy governs it")
				}
				if !reachableFromMySQLPods(policies, tls) {
					t.Error("the managed MySQL pods cannot reach escrow")
				}
			} else if !openTo(policies, tls) {
				t.Error("the TLS port is restricted although the deployment API policy is off")
			}
		})
	}
	t.Run("additional ingress", func(t *testing.T) {
		values := "auxiliary:\n  networkPolicy:\n    enabled: true\n    additionalIngress:\n      - from:\n          - namespaceSelector:\n              matchLabels:\n                kubernetes.io/metadata.name: monitoring\n        ports:\n          - port: 8082\n            protocol: TCP\n"
		_, policies, _, _ := renderedObjects(t, values)
		if len(policies) != 1 {
			t.Fatalf("%d policies", len(policies))
		}
		last := policies[0].Spec.Ingress[len(policies[0].Spec.Ingress)-1]
		if len(last.From) != 1 || last.From[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "monitoring" {
			t.Fatalf("additional rule not rendered: %+v", last)
		}
	})
	t.Run("values of a release before the switch", func(t *testing.T) {
		_, policies, _, _ := renderedObjects(t, "auxiliary:\n  networkPolicy: null\n")
		if len(policies) != 0 {
			t.Fatal("a release's values without auxiliary.networkPolicy rendered a policy")
		}
	})
}

// D1-a1: the operator container mounts its own projected aux-audience
// token and passes it to the capability probe.
func TestOperatorDeploymentProbeToken(t *testing.T) {
	requireHelm(t)
	deployment, _, _, _ := renderedObjects(t, "")
	spec := deployment.Spec.Template.Spec
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == "aux-probe-token" {
			vol = &spec.Volumes[i]
		}
	}
	if vol == nil || vol.Projected == nil || len(vol.Projected.Sources) != 1 || vol.Projected.Sources[0].ServiceAccountToken == nil {
		t.Fatalf("aux-probe-token volume %+v, want one projected ServiceAccount token", vol)
	}
	tok := vol.Projected.Sources[0].ServiceAccountToken
	if tok.Audience != "bloodraven-aux" || tok.ExpirationSeconds == nil || *tok.ExpirationSeconds != 3600 || tok.Path != "token" {
		t.Fatalf("token projection %+v", tok)
	}
	c := spec.Containers[0]
	mounted := slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool {
		return m.Name == "aux-probe-token" && m.MountPath == "/var/run/secrets/bloodraven/aux-probe" && m.ReadOnly
	})
	if !mounted {
		t.Fatalf("operator mounts %+v, want aux-probe-token read-only", c.VolumeMounts)
	}
	if !slices.Contains(c.Args, "--aux-probe-token-file=/var/run/secrets/bloodraven/aux-probe/token") {
		t.Fatalf("args %v lack --aux-probe-token-file", c.Args)
	}
}

// M3/M5: TokenReview creation is granted whatever the values: the
// deployment API's and every sidecar report's authentication need it.
func TestClusterRoleGrantsTokenReviews(t *testing.T) {
	requireHelm(t)
	for _, values := range []string{"", "auxiliary:\n  deployAPI:\n    enabled: false\n  networkPolicy:\n    enabled: true\n"} {
		_, _, role, _ := renderedObjects(t, values)
		if !grants(role.Rules)["authentication.k8s.io/tokenreviews create"] {
			t.Fatalf("values %q: the ClusterRole does not grant tokenreviews create", values)
		}
	}
}

// The probe's SelfSubjectAccessReview relies on system:basic-user, which
// every authenticated user holds: the chart grants nothing for it, and
// must not need to.
func TestChartReliesOnBasicUserForAccessReviews(t *testing.T) {
	requireHelm(t)
	_, _, role, out := renderedObjects(t, "")
	for perm := range grants(role.Rules) {
		if strings.Contains(perm, "selfsubjectaccessreviews") {
			t.Fatalf("the ClusterRole grants %s: the probe relies on system:basic-user instead", perm)
		}
	}
	if bytes.Contains(out, []byte("selfsubjectaccessreviews")) {
		t.Fatal("the chart names selfsubjectaccessreviews; the probe relies on system:basic-user")
	}
}
