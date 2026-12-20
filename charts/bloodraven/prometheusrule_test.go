package bloodraven_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"sigs.k8s.io/yaml"
)

// requirePromtool skips an alert-rule test when promtool is missing, except
// in CI, where the job installs promtool and a skip would hide a broken rule.
func requirePromtool(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("promtool")
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("promtool is required for the alert rule tests in CI: %v", err)
		}
		t.Skip("promtool is required for the alert rule tests")
	}
	return path
}

// TestExamplePrometheusRule checks every rule of examples/prometheusrule.yaml
// with promtool and runs the rule unit tests in
// testdata/prometheusrule_test.yaml against it.
func TestExamplePrometheusRule(t *testing.T) {
	promtool := requirePromtool(t)
	raw, err := os.ReadFile("../../examples/prometheusrule.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var rule struct {
		Spec struct {
			Groups []any `json:"groups"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(raw, &rule); err != nil {
		t.Fatal(err)
	}
	if len(rule.Spec.Groups) == 0 {
		t.Fatal("examples/prometheusrule.yaml has no rule groups")
	}
	// promtool reads a Prometheus rule file: the PrometheusRule's spec.
	rules, err := yaml.Marshal(map[string]any{"groups": rule.Spec.Groups})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rules.yaml"), rules, 0o600); err != nil {
		t.Fatal(err)
	}
	tests, err := os.ReadFile("testdata/prometheusrule_test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules_test.yaml"), tests, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"check", "rules", "rules.yaml"}, {"test", "rules", "rules_test.yaml"}} {
		cmd := exec.Command(promtool, args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("promtool %v: %v\n%s", args, err, out)
		}
	}
}

// TestServiceMonitorHonorsLabels pins honorLabels on the chart's
// ServiceMonitor: the operator's `namespace` label is the failover group's
// namespace, which the alerts in examples/prometheusrule.yaml and the
// dashboards group by, and the scrape target's namespace must not replace
// it.
func TestServiceMonitorHonorsLabels(t *testing.T) {
	requireHelm(t)
	out, err := exec.Command("helm", "template", "test", ".", "--namespace", "operator-system",
		"--set", "metrics.serviceMonitor.enabled=true").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, out)
	}
	var found bool
	for _, doc := range bytes.Split(out, []byte("\n---")) {
		var obj struct {
			Kind string `json:"kind"`
			Spec struct {
				Endpoints []struct {
					Port        string `json:"port"`
					HonorLabels bool   `json:"honorLabels"`
				} `json:"endpoints"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal(doc, &obj); err != nil || obj.Kind != "ServiceMonitor" {
			continue
		}
		found = true
		for _, ep := range obj.Spec.Endpoints {
			if !ep.HonorLabels {
				t.Errorf("ServiceMonitor endpoint %q does not set honorLabels", ep.Port)
			}
		}
	}
	if !found {
		t.Fatal("the chart renders no ServiceMonitor")
	}
}
