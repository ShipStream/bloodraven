package component

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/dst"
)

// Pin both sites' replacements (2501, 13970), a restart-floor peer
// that disappears (367, 2166), and a legacy former writer (12476).
// The quick schedules also have a previous emergency candidate (26088)
// or member (76974) whose publication outlives the emergency.
// The last schedule is the negative control: KILL did not end the
// promotion session and a clock must never settle that attempt.
func TestDSTRegression_D17(t *testing.T) {
	for _, seed := range []uint64{2501, 13970, 367, 2166, 12476, 26088, 76974, 51672} {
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
			witnessed := seed == 2501 || seed == 13970
			if strings.Contains(logs.String(), "primary re-assert authorized at the legacy deadline") == witnessed ||
				witnessed && !strings.Contains(logs.String(), "a silent witness pod no longer exists") {
				t.Fatalf("unexpected recovery path, witnessed=%t", witnessed)
			}
		})
	}
}
