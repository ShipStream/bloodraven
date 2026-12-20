package scenarios

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

func TestS32DenyMFGPatchVariant(t *testing.T) {
	for _, tc := range []struct {
		val  string
		want bool
	}{{"", false}, {"0", false}, {"1", true}, {"true", true}, {"yes", true}, {"no", false}} {
		got := s32DenyMFGPatch(func(k string) string {
			if k != s32DenyMFGPatchEnv {
				t.Fatalf("read %q", k)
			}
			return tc.val
		})
		if got != tc.want {
			t.Errorf("%s=%q: variant %v, want %v", s32DenyMFGPatchEnv, tc.val, got, tc.want)
		}
	}
}

func TestS32Denials(t *testing.T) {
	base := s32Denials(false)
	if len(base) != 1 || base[0].Resource != "mysqlfailovergroups/status" {
		t.Fatalf("default denials %+v, want the status subresource only", base)
	}
	variant := s32Denials(true)
	if len(variant) != 2 || variant[1].APIGroup != "shipstream.io" || variant[1].Resource != "mysqlfailovergroups" ||
		len(variant[1].Verbs) != 2 || variant[1].Verbs[0] != "patch" || variant[1].Verbs[1] != "update" {
		t.Fatalf("variant denials %+v, want status patch/update and mysqlfailovergroups patch/update", variant)
	}
}

func TestS32MarkerInConfigMap(t *testing.T) {
	for _, tc := range []struct {
		line string
		want bool
	}{
		{`{"level":"INFO","msg":"emergency promotion attempt recorded","attempt":"a1","candidate":"pdx","phase":"prepared","store":"configMap"}`, true},
		{`{"level":"INFO","msg":"emergency promotion attempt recorded","attempt":"a1","candidate":"pdx","phase":"prepared","store":"annotation"}`, false},
		{`level=INFO msg="emergency promotion attempt recorded" attempt=a1 candidate=pdx phase=intent store=configMap`, false},
		{`level=INFO msg="emergency promotion attempt recorded" attempt=a1 candidate=pdx phase=prepared store=configMap`, true},
		{`{"msg":"failover failed"}`, false},
	} {
		if got := s32MarkerInConfigMap(tc.line); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.line, got, tc.want)
		}
	}
}

func TestS32PreparedMarker(t *testing.T) {
	encode := func(as ...brcontroller.EmergencyAttempt) string {
		raw, err := brcontroller.EncodeEmergencyAttempts(as)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	prepared := brcontroller.EmergencyAttempt{V: 1, ID: "a1", Phase: brcontroller.AttemptPhasePrepared,
		Candidate: brcontroller.AttemptCandidate{Site: "pdx", ConnID: 7}}
	intent := prepared
	intent.Phase = brcontroller.AttemptPhaseIntent
	cm := func(uid, raw string) corev1.ConfigMap {
		return corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "lion-emergency-attempt-x",
			Labels: map[string]string{v1beta1.FailoverGroupUIDLabel: uid}}, Data: map[string]string{"attempt.json": raw}}
	}
	for _, tc := range []struct {
		name string
		cms  []corev1.ConfigMap
		want bool
	}{
		{"prepared marker of the candidate", []corev1.ConfigMap{cm("u1", encode(prepared))}, true},
		{"intent only", []corev1.ConfigMap{cm("u1", encode(intent))}, false},
		{"another group's", []corev1.ConfigMap{cm("u2", encode(prepared))}, false},
		{"none", nil, false},
		{"empty", []corev1.ConfigMap{cm("u1", "")}, false},
	} {
		got, err := s32PreparedMarker(tc.cms, "u1", "pdx")
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if (got != "") != tc.want {
			t.Errorf("%s: %q, want found=%v", tc.name, got, tc.want)
		}
	}
}
