package scenarios

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func s12Deployment(memory string, generation, observed int64, updated, available, total int32) *appsv1.Deployment {
	replicas := int32(1)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: generation},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "sidecar"},
				{Name: "mysql", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse(memory),
				}}},
			}}},
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: observed,
			UpdatedReplicas:    updated,
			AvailableReplicas:  available,
			Replicas:           total,
		},
	}
}

func s12Group(phase v1beta1.UpdatePhase, states map[string]v1beta1.SiteState) *v1beta1.MysqlFailoverGroup {
	mfg := &v1beta1.MysqlFailoverGroup{}
	mfg.Status.UpdatePhase = phase
	for _, name := range []string{"iad", "pdx", "reader"} {
		mfg.Spec.Sites = append(mfg.Spec.Sites, v1beta1.SiteSpec{Name: name})
		mfg.Status.Sites = append(mfg.Status.Sites, v1beta1.SiteStatus{Name: name, State: states[name]})
	}
	return mfg
}

// TestS12ObserveRejectsTheGapAfterAnEndedUpdate pins CI run 49594287702:
// an ordered update ended early (its primary watch timed out on DNS), the
// phase was empty for about a second before the next update started, the
// sites read 1 writable + 2 read-only, and the active site's Deployment
// still requested 384Mi. The old predicate (phase and states only) took
// that for completion; the new one also requires the Deployments rolled.
func TestS12ObserveRejectsTheGapAfterAnEndedUpdate(t *testing.T) {
	want := resource.MustParse(s12NewMemoryValue)
	mfg := s12Group("", map[string]v1beta1.SiteState{
		"pdx": v1beta1.SiteStateWritable, "iad": v1beta1.SiteStateReadOnly, "reader": v1beta1.SiteStateReadOnly,
	})
	if settled, msg := s12ClusterSettled(mfg); !settled {
		t.Fatalf("the status alone must look settled in this gap (that is the trap): %s", msg)
	}
	deps := map[string]*appsv1.Deployment{
		"iad":    s12Deployment("300Mi", 3, 3, 1, 1, 1),
		"pdx":    s12Deployment("384Mi", 2, 2, 1, 1, 1),
		"reader": s12Deployment("300Mi", 3, 3, 1, 1, 1),
	}
	rolled, why := s12DeploymentsRolled(mfg, deps, want)
	if rolled {
		t.Fatal("a group whose active site still requests the old memory was taken as rolled")
	}
	if !strings.Contains(why, "pdx=384Mi (want 300Mi)") {
		t.Fatalf("reason should name pdx's request: %s", why)
	}
}

func TestS12DeploymentsRolled(t *testing.T) {
	want := resource.MustParse(s12NewMemoryValue)
	mfg := s12Group("", nil)
	done := func() map[string]*appsv1.Deployment {
		return map[string]*appsv1.Deployment{
			"iad":    s12Deployment("300Mi", 3, 3, 1, 1, 1),
			"pdx":    s12Deployment("300Mi", 4, 4, 1, 1, 1),
			"reader": s12Deployment("300Mi", 3, 3, 1, 1, 1),
		}
	}
	if rolled, why := s12DeploymentsRolled(mfg, done(), want); !rolled {
		t.Fatalf("every site patched and rolled out must count as rolled: %s", why)
	}

	cases := map[string]func(map[string]*appsv1.Deployment){
		"generation not observed yet": func(d map[string]*appsv1.Deployment) { d["reader"].Status.ObservedGeneration = 2 },
		"new pod not available":       func(d map[string]*appsv1.Deployment) { d["reader"].Status.AvailableReplicas = 0 },
		"old pod still running":       func(d map[string]*appsv1.Deployment) { d["iad"].Status.Replicas = 2 },
		"new pod not created":         func(d map[string]*appsv1.Deployment) { d["iad"].Status.UpdatedReplicas = 0 },
		"deployment missing":          func(d map[string]*appsv1.Deployment) { delete(d, "pdx") },
		"memory request quantity differs": func(d map[string]*appsv1.Deployment) {
			d["pdx"] = s12Deployment("384Mi", 4, 4, 1, 1, 1)
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			deps := done()
			mutate(deps)
			if rolled, _ := s12DeploymentsRolled(mfg, deps, want); rolled {
				t.Fatal("must not count as rolled")
			}
		})
	}

	t.Run("equal quantity in another spelling", func(t *testing.T) {
		deps := done()
		deps["pdx"] = s12Deployment("307200Ki", 4, 4, 1, 1, 1)
		if rolled, why := s12DeploymentsRolled(mfg, deps, want); !rolled {
			t.Fatalf("300Mi written as 307200Ki is the same request: %s", why)
		}
	})
}

func TestS12ClusterSettled(t *testing.T) {
	healthy := map[string]v1beta1.SiteState{
		"pdx": v1beta1.SiteStateWritable, "iad": v1beta1.SiteStateReadOnly, "reader": v1beta1.SiteStateReadOnly,
	}
	if settled, msg := s12ClusterSettled(s12Group("", healthy)); !settled {
		t.Fatalf("healthy and no update must be settled: %s", msg)
	}
	if settled, _ := s12ClusterSettled(s12Group("UpdateReplica", healthy)); settled {
		t.Fatal("an update in progress must not be settled")
	}
	rolling := map[string]v1beta1.SiteState{
		"pdx": v1beta1.SiteStateWritable, "iad": v1beta1.SiteStateReadOnly, "reader": v1beta1.SiteStateUnreachable,
	}
	if settled, _ := s12ClusterSettled(s12Group("", rolling)); settled {
		t.Fatal("a site that is not read-only must not be settled")
	}
}
