package scenarios

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func TestSchedulableNodesInZone(t *testing.T) {
	node := func(name, zone string, cordoned bool) corev1.Node {
		return corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{zoneLabel: zone}},
			Spec:       corev1.NodeSpec{Unschedulable: cordoned},
		}
	}
	nodes := []corev1.Node{
		node("c", "us-east-1a", false),
		node("a", "us-east-1a", false),
		node("b", "us-east-1a", true),
		node("d", "us-east-1b", false),
		{ObjectMeta: metav1.ObjectMeta{Name: "unlabelled"}},
	}
	if got := schedulableNodesInZone(nodes, "us-east-1a"); !reflect.DeepEqual(got, []string{"a", "c"}) {
		t.Fatalf("schedulableNodesInZone = %v, want [a c]", got)
	}
	if got := schedulableNodesInZone(nodes, "us-east-1c"); len(got) != 0 {
		t.Fatalf("schedulableNodesInZone(empty zone) = %v", got)
	}
}

func TestS80EvictedOperator(t *testing.T) {
	if !s80EvictedOperator([]string{"db/mysql-x-iad-1", "bloodraven/bloodraven-6d9c-abcde"}, "bloodraven") {
		t.Fatal("the operator pod in its namespace was not recognised")
	}
	if s80EvictedOperator([]string{"db/bloodraven-6d9c-abcde"}, "bloodraven") {
		t.Fatal("a pod of another namespace was taken for the operator")
	}
}

func TestS81SelectProfile(t *testing.T) {
	group := func(profiles ...v1beta1.BackupProfile) *v1beta1.MysqlFailoverGroup {
		g := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "smoke"}}
		if profiles != nil {
			g.Spec.Backup = &v1beta1.BackupSpec{Profiles: profiles}
		}
		return g
	}
	s3 := v1beta1.BackupProfile{Name: "object-store", Storage: v1beta1.BackupStorage{Type: v1beta1.BackupStorageS3}}
	pvc := v1beta1.BackupProfile{Name: "local", Storage: v1beta1.BackupStorage{Type: v1beta1.BackupStoragePVC}}

	p, err := s81SelectProfile(group(pvc, s3), "object-store", "")
	if err != nil || p.Name != "object-store" {
		t.Fatalf("s81SelectProfile = %v, %v; want the S3 profile", p, err)
	}

	if _, err := s81SelectProfile(group(pvc), "local", ""); err == nil || isSkip(err) {
		t.Fatalf("a PVC profile must fail the precheck, got %v", err)
	}

	_, err = s81SelectProfile(group(), "object-store", "GCS backup storage is not supported by v1.8.3")
	if !isSkip(err) || !strings.Contains(err.Error(), "GCS backup storage") {
		t.Fatalf("missing profile with a reason = %v, want a skip with that reason", err)
	}
	_, err = s81SelectProfile(group(pvc), "object-store", "")
	if !isSkip(err) || !strings.Contains(err.Error(), S81ProfileEnv) {
		t.Fatalf("missing profile without a reason = %v, want a skip that names %s", err, S81ProfileEnv)
	}
}

func isSkip(err error) bool {
	var skip *runner.SkipError
	return errors.As(err, &skip)
}
