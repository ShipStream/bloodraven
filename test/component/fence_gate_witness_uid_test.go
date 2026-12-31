package component

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/controller"
)

// Repeat the original silent-witness schedules when the informer also
// saw the old UID. Dropping it from a listing is never a substitute for
// the uncached GET, even when the new pod is already vouching.
func TestFenceGateSidecars_WitnessWithListedUID(t *testing.T) {
	for _, when := range []string{"before demotion", "after demotion", "still present"} {
		t.Run(when, func(t *testing.T) {
			g := newSidecarGate(t)
			old := g.dc2.pod
			lookups := &podLookup{gone: map[string]bool{}, calls: map[string]int{}}
			g.tm.NoteLegacyEvidence(controller.LegacyEvidence{Listed: []controller.ListedPod{{Site: "dc2", Name: old, UID: "old-witness"}}})
			g.tm.SetPodGoneLookup(lookups.lookup)
			if when == "after demotion" {
				if partitionPrimary(g, 20*time.Second) != 0 {
					t.Fatal("setup: granted before replacement")
				}
			}
			lookups.mu.Lock()
			lookups.gone[old] = when != "still present"
			lookups.mu.Unlock()
			g.tm.NoteLegacyEvidence(controller.LegacyEvidence{Listed: []controller.ListedPod{}})
			replaced := replaceWitnessPodSilently(t, g)
			took := partitionPrimary(g, 2*time.Minute)
			lookups.mu.Lock()
			n := lookups.calls[old]
			lookups.mu.Unlock()
			if n == 0 || n > 60 {
				t.Fatalf("old witness looked up %d times", n)
			}
			if when == "still present" {
				if took != 0 {
					t.Fatal("a silent pod still present in the API must block")
				}
				return
			}
			if took == 0 || g.clock.Now().Before(replaced.Add(gateTiming.AttestationTTL())) {
				t.Fatalf("want promotion after the witness TTL, took %s", took)
			}
		})
	}
}
