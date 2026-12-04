package bloodraven_test

import (
	"os/exec"
	"strings"
	"testing"
)

// idAssignment: Platform leaves the operator pod's IDs to the platform
// (OpenShift's restricted-v2 SCC rejects a pod that asks for 65532), and
// the default renders the pod security context as before.
func TestOperatorIDAssignmentChart(t *testing.T) {
	requireHelm(t)
	render := func(args ...string) (string, error) {
		t.Helper()
		out, err := exec.Command("helm", append([]string{"template", "test", ".", "--namespace", "operator-system", "-s", "templates/deployment.yaml"}, args...)...).CombinedOutput()
		return string(out), err
	}
	const fixedIDs = `      securityContext:
        fsGroup: 65532
        runAsGroup: 65532
        runAsNonRoot: true
        runAsUser: 65532
        seccompProfile:
          type: RuntimeDefault
      terminationGracePeriodSeconds: 10`
	for name, args := range map[string][]string{
		"default":  nil,
		"Operator": {"--set", "idAssignment=Operator"},
		// Values of a release before this one, as --reuse-values renders them.
		"missing key": {"--set", "idAssignment=null"},
	} {
		out, err := render(args...)
		if err != nil {
			t.Fatalf("%s: helm template: %v: %s", name, err, out)
		}
		if !strings.Contains(out, fixedIDs) {
			t.Fatalf("%s: the operator pod's security context changed:\n%s", name, out)
		}
	}

	out, err := render("--set", "idAssignment=Platform")
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, out)
	}
	for _, id := range []string{"runAsUser", "runAsGroup", "fsGroup"} {
		if strings.Contains(out, id+":") {
			t.Fatalf("idAssignment=Platform still renders %s:\n%s", id, out)
		}
	}
	for _, keep := range []string{"runAsNonRoot: true", "type: RuntimeDefault", "readOnlyRootFilesystem: true", "allowPrivilegeEscalation: false"} {
		if !strings.Contains(out, keep) {
			t.Fatalf("idAssignment=Platform dropped %q:\n%s", keep, out)
		}
	}
	// User-supplied pod security context keys other than the IDs survive.
	out, err = render("--set", "idAssignment=Platform", "--set", "podSecurityContext.supplementalGroups[0]=5")
	if err != nil || !strings.Contains(out, "supplementalGroups:\n        - 5") {
		t.Fatalf("idAssignment=Platform dropped podSecurityContext.supplementalGroups: %v\n%s", err, out)
	}

	if out, err := render("--set", "idAssignment=Openshift"); err == nil || !strings.Contains(out, "idAssignment must be Operator or Platform") {
		t.Fatalf("an unknown idAssignment rendered: %v\n%s", err, out)
	}
}
