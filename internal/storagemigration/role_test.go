package storagemigration

import (
	"os"
	"sort"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// The example ClusterRoles grant what the command checks for, and nothing
// else: a permission the command gains must be added to an example, and an
// example must not hand out more than the command uses. The storage role
// grants nothing step 6 alone needs, so binding it does not hand out access
// to Secrets or workloads.
func TestExampleClusterRoleMatchesRequiredPermissions(t *testing.T) {
	checkExampleRole(t, "../../examples/storage-migrator-clusterrole.yaml", "bloodraven-storage-migrator", RequiredPermissions())
	checkExampleRole(t, "../../examples/owner-reference-migrator-clusterrole.yaml", "bloodraven-owner-reference-migrator", OwnerReferencePermissions(nil))
}

func checkExampleRole(t *testing.T, path, name string, perms []Permission) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.UnmarshalStrict(raw, &role); err != nil {
		t.Fatal(err)
	}
	if role.Name != name {
		t.Fatalf("the example role is named %q", role.Name)
	}
	granted := map[string]bool{}
	for _, rule := range role.Rules {
		names := rule.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, name := range names {
					for _, verb := range rule.Verbs {
						p := Permission{Group: group, Resource: resource, Name: name, Verb: verb}
						if res, sub, ok := strings.Cut(resource, "/"); ok {
							p.Resource, p.Subresource = res, sub
						}
						granted[p.String()] = true
					}
				}
			}
		}
	}
	required := map[string]bool{}
	for _, p := range perms {
		required[p.String()] = true
	}
	var missing, extra []string
	for p := range required {
		if !granted[p] {
			missing = append(missing, p)
		}
	}
	for p := range granted {
		if !required[p] {
			extra = append(extra, p)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing)+len(extra) > 0 {
		t.Fatalf("%s does not match the command's permissions:\n  missing: %v\n  not needed: %v", path, missing, extra)
	}
}
