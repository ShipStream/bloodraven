package scenarios

import (
	"testing"

	"github.com/shipstream/bloodraven/internal/playground/runner"
)

// Scenario 62 (#212) is destructive (it fails a full-instance restore after
// its DROP), so it starts from a reset in the release and full profiles.
func TestScenario62RegisteredAndProfiled(t *testing.T) {
	s, ok := runner.DefaultRegistry.Get(s62ID)
	if !ok {
		t.Fatalf("scenario %s is not registered", s62ID)
	}
	if s.Quarantine != "" || s.Timeout <= 0 || !s.ResetBeforeRunAll {
		t.Fatalf("scenario %s: quarantine=%q timeout=%s reset=%v", s62ID, s.Quarantine, s.Timeout, s.ResetBeforeRunAll)
	}
	all := runner.DefaultRegistry.List()
	if !inventoryContains(runner.SelectForProfile(all, runner.ProfileFull), s62ID) {
		t.Errorf("scenario %s must appear in the full profile", s62ID)
	}
	if !inventoryContains(runner.SelectForProfile(all, runner.ProfileRelease), s62ID) {
		t.Errorf("scenario %s must appear in the release profile", s62ID)
	}
	if inventoryContains(runner.SelectForProfile(all, runner.ProfileSmoke), s62ID) {
		t.Errorf("scenario %s must not be in the smoke profile", s62ID)
	}
}
