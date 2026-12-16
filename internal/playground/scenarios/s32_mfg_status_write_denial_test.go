package scenarios

import "testing"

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
		len(variant[1].Verbs) != 1 || variant[1].Verbs[0] != "patch" {
		t.Fatalf("variant denials %+v, want status patch/update and mysqlfailovergroups patch", variant)
	}
}

func TestS32MarkerInConfigMap(t *testing.T) {
	for _, tc := range []struct {
		line string
		want bool
	}{
		{`{"level":"INFO","msg":"emergency promotion attempt recorded","attempt":"a1","candidate":"pdx","phase":"prepared","store":"configMap"}`, true},
		{`{"level":"INFO","msg":"emergency promotion attempt recorded","attempt":"a1","candidate":"pdx","phase":"prepared","store":"annotation"}`, false},
		{`level=INFO msg="emergency promotion attempt recorded" attempt=a1 candidate=pdx phase=intent store=configMap`, true},
		{`{"msg":"failover failed"}`, false},
	} {
		if got := s32MarkerInConfigMap(tc.line); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.line, got, tc.want)
		}
	}
}
