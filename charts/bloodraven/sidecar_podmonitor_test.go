package bloodraven_test

import (
	"bytes"
	"encoding/json"
	"io"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"
)

// sidecarPodMonitor is the part of a PodMonitor the tests check.
type sidecarPodMonitor struct {
	Metadata struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Selector struct {
			MatchLabels map[string]string `json:"matchLabels"`
		} `json:"selector"`
		NamespaceSelector struct {
			Any        bool     `json:"any"`
			MatchNames []string `json:"matchNames"`
		} `json:"namespaceSelector"`
		PodMetricsEndpoints []struct {
			Port          string `json:"port"`
			Path          string `json:"path"`
			Interval      string `json:"interval"`
			ScrapeTimeout string `json:"scrapeTimeout"`
			HonorLabels   bool   `json:"honorLabels"`
		} `json:"podMetricsEndpoints"`
	} `json:"spec"`
}

// renderSidecarPodMonitors renders the chart with values and returns its
// PodMonitors.
func renderSidecarPodMonitors(t *testing.T, values string) []sidecarPodMonitor {
	t.Helper()
	cmd := exec.Command("helm", "template", "test", ".", "--namespace", "operator-system", "--values", "-")
	cmd.Stdin = strings.NewReader(values)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, out)
	}
	var monitors []sidecarPodMonitor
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
		if meta.Kind != "PodMonitor" {
			continue
		}
		var m sidecarPodMonitor
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		monitors = append(monitors, m)
	}
	return monitors
}

func TestSidecarPodMonitorIsOptIn(t *testing.T) {
	requireHelm(t)
	if got := renderSidecarPodMonitors(t, ""); len(got) != 0 {
		t.Fatalf("the default chart renders %d PodMonitors, want none", len(got))
	}
}

// The PodMonitor selects every managed MySQL pod, in any namespace by
// default, and scrapes the sidecar's own metrics port by name.
func TestSidecarPodMonitorScrapesEveryManagedMySQLPod(t *testing.T) {
	requireHelm(t)
	got := renderSidecarPodMonitors(t, "metrics:\n  sidecarPodMonitor:\n    enabled: true\n")
	if len(got) != 1 {
		t.Fatalf("PodMonitors = %d, want 1", len(got))
	}
	m := got[0]
	if m.Metadata.Namespace != "operator-system" {
		t.Errorf("namespace = %q, want the release namespace", m.Metadata.Namespace)
	}
	wantSelector := map[string]string{"app.kubernetes.io/name": "mysql", "app.kubernetes.io/managed-by": "bloodraven"}
	if !reflect.DeepEqual(m.Spec.Selector.MatchLabels, wantSelector) {
		t.Errorf("selector = %v, want %v", m.Spec.Selector.MatchLabels, wantSelector)
	}
	if !m.Spec.NamespaceSelector.Any || len(m.Spec.NamespaceSelector.MatchNames) != 0 {
		t.Errorf("namespaceSelector = %+v, want any: true", m.Spec.NamespaceSelector)
	}
	if len(m.Spec.PodMetricsEndpoints) != 1 {
		t.Fatalf("podMetricsEndpoints = %+v, want 1", m.Spec.PodMetricsEndpoints)
	}
	ep := m.Spec.PodMetricsEndpoints[0]
	// The operator's pod template names the sidecar's port sidecar-metrics
	// (9180); the API port 8080 must not be scraped.
	if ep.Port != "sidecar-metrics" || ep.Path != "/metrics" || ep.Interval != "30s" || ep.ScrapeTimeout != "10s" {
		t.Errorf("endpoint = %+v", ep)
	}
	if ep.HonorLabels {
		t.Error("honorLabels is set: the target's namespace and pod must label the sidecar's series")
	}
}

func TestSidecarPodMonitorNamespacesAndLabels(t *testing.T) {
	requireHelm(t)
	got := renderSidecarPodMonitors(t, `metrics:
  sidecarPodMonitor:
    enabled: true
    namespaces: [orders, billing]
    interval: 15s
    scrapeTimeout: 5s
    labels:
      release: prometheus
`)
	if len(got) != 1 {
		t.Fatalf("PodMonitors = %d, want 1", len(got))
	}
	m := got[0]
	if m.Spec.NamespaceSelector.Any || !reflect.DeepEqual(m.Spec.NamespaceSelector.MatchNames, []string{"orders", "billing"}) {
		t.Errorf("namespaceSelector = %+v, want matchNames [orders billing]", m.Spec.NamespaceSelector)
	}
	if m.Metadata.Labels["release"] != "prometheus" {
		t.Errorf("labels = %v, want release=prometheus", m.Metadata.Labels)
	}
	if ep := m.Spec.PodMetricsEndpoints[0]; ep.Interval != "15s" || ep.ScrapeTimeout != "5s" {
		t.Errorf("endpoint = %+v, want interval 15s, scrapeTimeout 5s", ep)
	}
}
