package dst

import (
	"testing"
	"time"
)

// TestJudgeUnaddressedAnswer pins the bound on answers that name a site
// without its pod (review 3, opus F5): only the pending window of a
// promotion of that site, pendingPromotionTTL from its record, makes one
// the operator's, and only then is it pod activity that holds the
// re-assert's pod window open. Any other is UnaddressedAnswer, and pushes
// no window past the trial's end.
func TestJudgeUnaddressedAnswer(t *testing.T) {
	rec := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	const ttl = 30 * time.Second
	cases := []struct {
		name     string
		pending  string
		at       time.Time
		now      time.Time
		activity bool
	}{
		{"inside the pending window", "beta", rec, rec.Add(ttl), true},
		{"past the pending window", "beta", rec, rec.Add(ttl + time.Second), false},
		{"another site's promotion", "alpha", rec, rec.Add(time.Second), false},
		{"no promotion pending", "", time.Time{}, rec, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := attemptCheckRunner()
			r.cluster.BeginPoll(40)
			r.judgeUnaddressedAnswer("beta", tc.now, tc.pending, tc.at, ttl)
			// A second answer of the same kind reports nothing new.
			r.judgeUnaddressedAnswer("beta", tc.now, tc.pending, tc.at, ttl)
			_, noted := r.podActivity["beta"]
			if noted != tc.activity {
				t.Fatalf("pod activity noted = %v, want %v", noted, tc.activity)
			}
			want := 0
			if !tc.activity {
				want = 1
			}
			if got := countInvariant(r.violations, "UnaddressedAnswer"); got != want {
				t.Fatalf("UnaddressedAnswer reported %d times, want %d: %v", got, want, r.violations)
			}
		})
	}
}

func countInvariant(vs []Violation, inv string) int {
	n := 0
	for _, v := range vs {
		if v.Invariant == inv {
			n++
		}
	}
	return n
}
