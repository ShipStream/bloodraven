package controller

import (
	"slices"
	"testing"

	"github.com/shipstream/bloodraven/internal/state"
)

// V12: a site that was the group's writer stays a suspect whatever its
// role now: a human who changes a partitioned primary to disaster-recovery
// only (or to a reader) mid-incident does not make it unable to write.
// Only the Unreachable or Unknown expansion is limited to promotable
// sites (scenario 58).
func TestPossibleOldPrimaries_RoleChangedHistoricalWriterStaysASuspect(t *testing.T) {
	for _, role := range []state.SiteRole{state.SiteRoleDROnly, state.SiteRoleReadOnly} {
		t.Run(string(role), func(t *testing.T) {
			for _, history := range []string{"lastFailoverTarget", "lastPrimary", "lastActiveSite", "writable"} {
				tm, _, _, _ := newGateTopologyManager(t)
				tm.mu.Lock()
				dc1 := tm.getSite("dc1")
				dc1.role = role
				dc1.state = state.StateUnreachable
				switch history {
				case "lastFailoverTarget":
					tm.lastFailoverTarget = "dc1"
				case "lastPrimary":
					tm.lastPrimarySite = "dc1"
				case "lastActiveSite":
					tm.lastActiveSite = "dc1"
				case "writable":
					dc1.state = state.StateWritable
				}
				tm.mu.Unlock()
				if got := tm.possibleOldPrimaries("dc2"); !slices.Contains(got, "dc1") {
					t.Errorf("%s: suspects %v omit dc1, the %s, after its role changed to %s", history, got, history, role)
				}
			}
		})
	}
}
