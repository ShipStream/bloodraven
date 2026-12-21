package controller

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func drainPullSecretEvents(rec *record.FakeRecorder, reason string) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, " "+reason+" ") {
				out = append(out, e)
			}
		default:
			return out
		}
	}
}

func TestWarnOnImagePullSecrets(t *testing.T) {
	pullSecret := func(name string, typ corev1.SecretType) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: newTestFG().Namespace}, Type: typ}
	}
	cases := []struct {
		name   string
		site   []string
		backup []string
		want   []string // one substring per expected Event; none for no Event
	}{
		{name: "unset"},
		{name: "valid", site: []string{"json", "cfg"}, backup: []string{"json"}},
		{name: "missing site Secret", site: []string{"json", "typo"}, want: []string{`spec.imagePullSecrets: "typo" not found`}},
		{name: "wrong type", site: []string{"opaque"}, want: []string{`spec.imagePullSecrets: "opaque" has type "Opaque"`}},
		{name: "backup list reported on its own", site: []string{"json"}, backup: []string{"gone"}, want: []string{`spec.backup.imagePullSecrets: "gone" not found`}},
		{name: "both lists", site: []string{"a-gone", "opaque"}, backup: []string{"gone"}, want: []string{
			`spec.imagePullSecrets: "a-gone" not found; "opaque" has type`,
			`spec.backup.imagePullSecrets: "gone" not found`,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			for _, n := range tc.site {
				fg.Spec.ImagePullSecrets = append(fg.Spec.ImagePullSecrets, corev1.LocalObjectReference{Name: n})
			}
			if tc.backup != nil {
				fg.Spec.Backup = &v1beta1.BackupSpec{}
				for _, n := range tc.backup {
					fg.Spec.Backup.ImagePullSecrets = append(fg.Spec.Backup.ImagePullSecrets, corev1.LocalObjectReference{Name: n})
				}
			}
			r, _ := newReconciler(fg,
				pullSecret("json", corev1.SecretTypeDockerConfigJson),
				pullSecret("cfg", corev1.SecretTypeDockercfg),
				pullSecret("opaque", corev1.SecretTypeOpaque))
			rec := record.NewFakeRecorder(10)
			r.Recorder = rec
			r.warnOnImagePullSecrets(context.Background(), fg)
			got := drainPullSecretEvents(rec, v1beta1.EventImagePullSecretInvalid)
			if len(got) != len(tc.want) {
				t.Fatalf("events = %q, want %d", got, len(tc.want))
			}
			for i, want := range tc.want {
				if !strings.HasPrefix(got[i], "Warning ") || !strings.Contains(got[i], want) {
					t.Errorf("event %d = %q, want a Warning containing %q", i, got[i], want)
				}
			}
		})
	}
}
