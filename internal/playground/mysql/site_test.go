package mysql

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
)

func TestLoadCredentialsReadsTheGroupsOperatorSecret(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	group := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "smoke", Namespace: "db"},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "smoke-operator"},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "smoke-operator", Namespace: "db"},
		Data:       map[string][]byte{"username": []byte("bloodraven"), "password": []byte("pw")},
	}
	k := &pgkube.Client{
		Kubernetes: fake.NewSimpleClientset(secret),
		Controller: ctrlfake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(group).Build(),
	}
	got, err := LoadCredentials(context.Background(), k, "db", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if got.RootUser != "bloodraven" || got.RootPassword != "pw" {
		t.Fatalf("LoadCredentials = %+v, want the operator account", got)
	}

	secret.Data = map[string][]byte{"password": []byte("pw")}
	k.Kubernetes = fake.NewSimpleClientset(secret)
	if _, err := LoadCredentials(context.Background(), k, "db", "smoke"); err == nil {
		t.Fatal("a Secret without username must be refused")
	}
}
