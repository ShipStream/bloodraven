package runner_test

import (
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

type ghWorkflow struct {
	On   map[string]any
	Jobs map[string]ghJob
}

type ghJob struct {
	Uses  string         `json:"uses"`
	Needs any            `json:"needs"`
	With  map[string]any `json:"with"`
}

func readWorkflows(t *testing.T) map[string]ghWorkflow {
	t.Helper()
	dir := filepath.Join("..", "..", "..", ".github", "workflows")
	paths, err := filepath.Glob(filepath.Join(dir, "*.yml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no workflows under %s: %v", dir, err)
	}
	out := map[string]ghWorkflow{}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		// sigs.k8s.io/yaml reads YAML 1.1, where an unquoted `on` key is the
		// boolean true.
		on, ok := doc["on"]
		if !ok {
			on = doc["true"]
		}
		var w ghWorkflow
		if err := yaml.Unmarshal(raw, &w); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		w.On, _ = on.(map[string]any)
		out[filepath.Base(p)] = w
	}
	return out
}

func triggers(w ghWorkflow) []string {
	var ts []string
	for k := range w.On {
		ts = append(ts, k)
	}
	sort.Strings(ts)
	return ts
}

func needsList(j ghJob) []string {
	switch n := j.Needs.(type) {
	case string:
		return []string{n}
	case []any:
		var out []string
		for _, v := range n {
			if s, ok := v.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

// TestArm64E2EOnlyOnReleases pins where the arm64 E2E runs: as a gate of
// the release workflow, before the release is drafted, and by manual
// dispatch. It must never be wired into pull requests, pushes to branches
// or the nightly schedule, and no other workflow may run E2E on arm64.
func TestArm64E2EOnlyOnReleases(t *testing.T) {
	wfs := readWorkflows(t)

	arm, ok := wfs["e2e-arm64.yml"]
	if !ok {
		t.Fatal("e2e-arm64.yml is missing")
	}
	if got, want := triggers(arm), []string{"workflow_call", "workflow_dispatch"}; !slices.Equal(got, want) {
		t.Errorf("e2e-arm64.yml triggers = %v, want %v (releases and manual runs only)", got, want)
	}

	rel := wfs["release.yml"]
	if got := triggers(rel); !slices.Equal(got, []string{"push"}) {
		t.Errorf("release.yml triggers = %v, want [push] (tags)", got)
	}
	push, _ := rel.On["push"].(map[string]any)
	if _, ok := push["branches"]; ok || push["tags"] == nil {
		t.Errorf("release.yml must trigger on tag pushes only, got %v", rel.On["push"])
	}

	gate := ""
	for name, w := range wfs {
		for job, j := range w.Jobs {
			if strings.HasSuffix(j.Uses, "/e2e-arm64.yml") {
				if name != "release.yml" {
					t.Errorf("%s job %s calls e2e-arm64.yml; only release.yml may", name, job)
					continue
				}
				gate = job
			}
			if arch, _ := j.With["arch"].(string); arch != "" && arch != "amd64" && name != "e2e-arm64.yml" {
				t.Errorf("%s job %s runs on %s; non-amd64 E2E belongs in e2e-arm64.yml only", name, job, arch)
			}
		}
	}
	if gate == "" {
		t.Fatal("release.yml has no job that calls e2e-arm64.yml")
	}
	if needs := needsList(rel.Jobs["draft-release"]); !slices.Contains(needs, gate) {
		t.Errorf("release.yml draft-release needs %v; it must need the arm64 gate %q so a failure blocks the release", needs, gate)
	}
}
