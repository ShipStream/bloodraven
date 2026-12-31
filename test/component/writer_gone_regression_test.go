package component

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/dst"
)

// A manager replacement interrupts the promotion before the target can
// take writes. Its original pod then disappears. Only a labelled lift of
// the source may pass the missing pod, keeping the grant for other gates.
func TestDSTRegression_LegacyGrantGone(t *testing.T) {
	for _, tc := range []struct {
		seed      uint64
		authority string
	}{
		{43107, "lastFailoverTarget"},
		{43914, "lastPrimary"},    // unconfirmed target names the replaced peer
		{79572, "lastActiveSite"}, // restarted after the replacement
		{54991, ""},               // operator died during the first clear
		{102789, ""},              // operator died during the second clear
	} {
		t.Run(fmt.Sprint(tc.seed), func(t *testing.T) {
			var logs bytes.Buffer
			r := dst.RunTrial(dst.GeneratePlannedTrial(tc.seed), true, slog.NewTextHandler(&logs, nil))
			raw := r.Planned.Object.Annotations[v1beta1.LastWriterAnnotation]
			if !strings.Contains(raw, `"grants":[{"site":"beta","pod":"mysql-beta-0"`) {
				t.Errorf("missing original grant: %s", raw)
			}
			wantLift := tc.authority != ""
			for _, s := range r.FinalTruth {
				if s.Writable() != (wantLift && s.Name == "alpha") {
					t.Errorf("unexpected final writer state for %s: %t", s.Name, s.Writable())
				}
			}
			count := strings.Count(logs.String(), "primary re-assert authorized at the legacy deadline")
			if !wantLift {
				if count != 0 || strings.Contains(raw, "clearsAcknowledgedForUID") {
					t.Errorf("time settled a missing SQL reply: %s", raw)
				}
				if len(r.Violations) == 0 || r.Violations[0].Invariant != "WedgedNoPrimary" {
					t.Fatalf("expected the unresolved clear to keep the group fenced: %v", r.Violations)
				}
				for _, v := range r.Violations[1:] {
					if tc.seed != 102789 || v.Invariant != "FencedSourceNeverHealed" {
						t.Error(v)
					}
				}
				return
			}
			for _, v := range r.Violations {
				t.Error(v)
			}
			if count != 1 || !strings.Contains(logs.String(), "authority="+tc.authority+" peers=beta/mysql-beta-0 path=deadline") {
				t.Errorf("want one labelled re-assert under %s, got %d authorizations", tc.authority, count)
			}
		})
	}
}

// Pin both sites' replacements (2501, 13970), a restart-floor peer
// that disappears (367, 2166), and a legacy former writer (5845).
// The quick schedules also have a previous emergency candidate (26088)
// or member (76974) whose publication outlives the emergency.
// The last schedule is the negative control: KILL did not end the
// promotion session and a clock must never settle that attempt.
func TestDSTRegression_D17(t *testing.T) {
	for _, seed := range []uint64{2501, 13970, 367, 2166, 5845, 12476, 26088, 76974, 51672} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			var logs bytes.Buffer
			generate := dst.GeneratePlannedTrial
			if seed == 26088 || seed == 76974 {
				generate = dst.GenerateTrial
			}
			result := dst.RunTrial(generate(seed), true, slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
			writers := 0
			for _, site := range result.FinalTruth {
				if site.Writable() {
					writers++
				}
			}
			if seed == 51672 {
				if writers != 0 || len(result.Violations) != 1 || result.Violations[0].Invariant != "WedgedNoPrimary" || !strings.Contains(logs.String(), "its session outlived KILL") {
					t.Fatalf("expected the unresolved session to keep the group fenced, writers=%d violations=%v\n%s", writers, result.Violations, logs.String())
				}
				return
			}
			if len(result.Violations) != 0 || writers != 1 {
				t.Fatalf("want one writer and no violation, writers=%d violations=%v\n%s", writers, result.Violations, logs.String())
			}
			if seed == 12476 {
				// The manager changed before the handoff could grant beta
				// writes. Only the abort lifts alpha. Beta still has its
				// original pod, behind both fences and replicating again.
				if !strings.Contains(logs.String(), "write grant held before the clears") ||
					!strings.Contains(logs.String(), "maintenance handoff aborted; source unfenced") ||
					strings.Contains(logs.String(), "primary re-assert authorized at the legacy deadline") ||
					len(result.Grants) != 1 {
					t.Fatalf("expected only the handoff abort, grants=%+v", result.Grants)
				}
				g := result.Grants[0]
				if g.Site != "alpha" || g.Actor != dst.ActorUpdate || g.Kind != dst.EvSetRO ||
					g.Path != "" || len(g.Ghosts) != 0 || len(g.Others) != 1 {
					t.Fatalf("unexpected grant: %+v", g)
				}
				peer := g.Others[0]
				if peer.Name != "beta" || peer.Incarnation != 0 || peer.Crashed || !peer.ReadOnly ||
					!peer.SuperReadOnly || !peer.ReplConfig || !peer.IORunning || !peer.SQLRunning {
					t.Fatalf("beta at source release: %+v", peer)
				}
				return
			}
			witnessed := seed == 2501 || seed == 13970
			if strings.Contains(logs.String(), "primary re-assert authorized at the legacy deadline") == witnessed ||
				witnessed && !strings.Contains(logs.String(), "a silent witness pod no longer exists") {
				t.Fatalf("unexpected recovery path, witnessed=%t", witnessed)
			}
		})
	}
}
