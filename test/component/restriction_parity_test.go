package component

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// TestRestrictionRepairVerifierParity (#400): the verifier now judges
// restrictions from the snapshot's filtered, folded index instead of each
// account's whole array. Over the same server rows it must still agree with
// the legacy restriction repair, which reads and decodes every array
// itself: the verifier reports drift exactly when the repair lifts a
// restriction (issues a GRANT on the legacy escaped spelling), and a
// column over the snapshot's per-column limit is inconclusive, never
// undecodable and never verified.
//
// Each case brings a tenant (owner, plus SELECT for a shared grants[]
// principal) to Ready on dc1, seeds restrictions on dc2 directly, fails
// over to dc2 and reconciles once: the verdict comes from the verification
// counter and the repair's lifts from dc2's statements. A verified tenant
// is then pushed through a full apply (a generation bump) to show the
// repair would lift nothing either.
func TestRestrictionRepairVerifierParity(t *testing.T) {
	const reader = "reader"
	legacy := strings.ReplaceAll(mdbDatabase, "_", `\_`)
	noise := make([]string, 500)
	for i := range noise {
		noise[i] = fmt.Sprintf("other_schema_%05d", i)
	}
	// Over the snapshot's 4 MiB per-column limit (about 56 bytes each).
	huge := make([]string, 90_000)
	for i := range huge {
		huge[i] = fmt.Sprintf("other_schema_%06d", i)
	}
	type seed struct {
		user string
		dbs  []string
	}
	cases := []struct {
		name  string
		lcn   int64
		seeds []seed
		// want is the verification result: verified, drift or
		// inconclusive.
		want string
	}{
		{name: "no restrictions", want: "verified"},
		{name: "legacy spelling on the owner", seeds: []seed{{mdbOwnerUser, []string{legacy}}}, want: "drift"},
		{name: "real spelling on the owner", seeds: []seed{{mdbOwnerUser, []string{mdbDatabase}}}, want: "verified"},
		{name: "legacy spelling on the shared principal", seeds: []seed{{reader, []string{legacy}}}, want: "drift"},
		{name: "other schemas only", seeds: []seed{{reader, noise}, {mdbOwnerUser, noise}}, want: "verified"},
		{name: "legacy spelling among other schemas", seeds: []seed{{reader, append([]string{legacy}, noise...)}}, want: "drift"},
		{name: "grantor blocked on the legacy spelling", seeds: []seed{{"operator", []string{legacy}}, {mdbOwnerUser, []string{legacy}}}, want: "verified"},
		{name: "grantor restricted elsewhere", seeds: []seed{{"operator", noise[:5]}, {mdbOwnerUser, []string{legacy}}}, want: "drift"},
		{name: "folded spelling, lower_case_table_names=1", lcn: 1, seeds: []seed{{mdbOwnerUser, []string{strings.ToUpper(legacy)}}}, want: "drift"},
		{name: "folded spelling, lower_case_table_names=2", lcn: 2, seeds: []seed{{reader, []string{strings.ToUpper(legacy)}}}, want: "drift"},
		{name: "other case without folding", seeds: []seed{{mdbOwnerUser, []string{strings.ToUpper(legacy)}}}, want: "verified"},
		{name: "oversized shared principal", seeds: []seed{{reader, append([]string{legacy}, huge...)}}, want: "inconclusive"},
		{name: "oversized operator account", seeds: []seed{{"operator", huge}}, want: "inconclusive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs := verifyObjects(func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: reader, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
			})
			h := newMdbVerifyHarness(t, objs...)
			for _, s := range h.servers {
				s.AddUser(reader, "reader-pw")
				s.LowerCaseTableNames = tc.lcn
			}
			h.readyAndApplied()
			dc2 := h.servers["dc2"]
			for _, s := range tc.seeds {
				dc2.SeedRestrictions(s.user, "%", []string{"SELECT", "INSERT"}, s.dbs...)
			}

			count := func(result string) float64 {
				return testutil.ToFloat64(metrics.MysqlDatabaseVerificationsTotal.WithLabelValues(mdbNamespace, mdbGroupName, result))
			}
			before := map[string]float64{}
			for _, r := range []string{"verified", "drift", "inconclusive"} {
				before[r] = count(r)
			}
			mark := dc2.StatementCount()
			h.promote("dc2")
			h.reconcile()
			var got []string
			for _, r := range []string{"verified", "drift", "inconclusive"} {
				if count(r) > before[r] {
					got = append(got, r)
				}
			}
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("verification results %v, want [%s]", got, tc.want)
			}
			lifts := liftStatements(dc2.StatementsSince(mark), legacy)
			switch tc.want {
			case "drift":
				if len(lifts) == 0 {
					t.Fatalf("the verifier reported drift but the repair lifted nothing: %q", dc2.StatementsSince(mark))
				}
			case "verified":
				if len(dc2.StatementsSince(mark)) != 0 {
					t.Fatalf("a verified tenant issued statements: %q", dc2.StatementsSince(mark))
				}
				// What the repair would do: a full apply.
				h.update(func(*v1beta1.MysqlDatabase) {})
				mark = dc2.StatementCount()
				h.reconcile()
				if lifts := liftStatements(dc2.StatementsSince(mark), legacy); len(lifts) != 0 {
					t.Fatalf("the verifier certified a tenant the repair then lifted restrictions for: %q", lifts)
				}
			}
			h.requireReady()
		})
	}
}

// liftStatements are the repair's GRANTs on the legacy escaped spelling
// (folded spellings included).
func liftStatements(stmts []string, legacy string) []string {
	var out []string
	for _, s := range stmts {
		if strings.HasPrefix(s, "GRANT ") && strings.Contains(strings.ToLower(s), "on `"+strings.ToLower(legacy)+"`.*") {
			out = append(out, s)
		}
	}
	return out
}
