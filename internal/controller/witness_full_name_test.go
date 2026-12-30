package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Only the vanished witness is transient. The other site either loses
// its primary or has a standing writable read that blocks a re-assertion.
func TestWitnessFullName(t *testing.T) {
	for _, path := range []string{"emergency", "reassert"} {
		for _, source := range []string{"relay", "own", "listed", "sql"} {
			for _, length := range []int{62, 63, 69} {
				if length > 63 && source != "own" {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/%d", path, source, length), func(t *testing.T) {
					tm, primary, peer, clk := newGateTopologyManager(t)
					witness, other := "dc2", "dc1"
					state := sidecar.FenceStateWritable
					if path == "reassert" {
						tm, primary, peer, _ = fencedPrimaryAfterOutage(t, "dc1")
						clk = tm.clock.(*clock.FakeClock)
						peer.superReadOnly = true
						witness, other = "dc1", "dc2"
						state = sidecar.FenceStateFenced
					} else {
						tm.SetFenceGateCoverageForTest(clk.Now())
					}
					name := strings.Repeat("w", min(length, 63))
					if length > 63 {
						name += ".extra"
					}
					current := []ListedPod{witnessCensusPod("dc1", gatePod("dc1")), witnessCensusPod("dc2", gatePod("dc2"))}
					before := append([]ListedPod{witnessCensusPod("dc2", "mysql-dc2-old")}, current...)
					if source == "listed" {
						before = append(before, witnessCensusPod(witness, name))
					}
					listClearPods(tm, before...)
					var gone time.Time
					gets := 0
					tm.SetPodGoneLookup(func(_ context.Context, pod string) (bool, error) {
						if pod == name {
							gets++
							if gone.IsZero() {
								gone = clk.Now()
							}
							return true, nil
						}
						if length > 63 && pod == podHostname(name) {
							t.Fatal("looked up the SQL prefix")
						}
						return pod == "mysql-dc2-old", nil
					})
					var relays []sidecar.PeerFenceReport
					switch source {
					case "relay":
						relays = []sidecar.PeerFenceReport{{Site: witness, Pod: name, Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly, AgeMs: 5000}}}
					case "own":
						reportWitnessCensus(tm, witness, name, sidecar.FenceStateReadOnly, time.Second, nil)
					}
					if source == "sql" || source == "listed" || length > 63 {
						got := tm.observeSQL(witness, mysql.IdentityProbe{Hostname: podHostname(name), ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
						if (length > 63 || source == "sql" && length == 63) && got != "" {
							t.Fatalf("SQL prefix identified %q", got)
						}
						if len(name) >= maxPodHostnameLen && source != "listed" && tm.fence.pods[witness][podHostname(name)] != nil {
							t.Fatal("an unmatched SQL hostname created a witness contact")
						}
					}
					reportWitnessCensus(tm, other, gatePod(other), state, time.Second, current, relays...)
					start := clk.Now()
					if path == "emergency" {
						pollN(tm, 3)
						clk.Advance(time.Second)
						loseSite(primary)
						for clk.Since(start) < 2*time.Minute && !promoted(peer) {
							reportWitnessCensus(tm, "dc2", gatePod("dc2"), sidecar.FenceStateReadOnly, clk.Since(start), current[1:])
							pollFor(tm, clk, tm.cfg.PollIntervalDuration())
						}
					} else {
						tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
						for i := 0; i < 60 && !mockWritable(primary); i++ {
							clk.Advance(2 * time.Second)
							listClearPods(tm, current...)
							if i%2 == 0 {
								for _, site := range []string{"dc1", "dc2"} {
									sidecarAsks(tm, site, time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
								}
							}
							pollN(tm, 1)
							if mockWritable(peer) {
								t.Fatal("peer was granted writes")
							}
						}
					}
					recovered := promoted(peer)
					if path == "reassert" {
						recovered = mockWritable(primary)
					}
					t.Logf("recovered=%t elapsed=%v GETs=%d", recovered, clk.Since(start), gets)
					if source == "sql" && length == 63 {
						if gets != 0 {
							t.Fatal("a SQL-only prefix supplied absence")
						}
						return
					}
					if !recovered || gets == 0 || clk.Now().Before(gone.Add(gateTiming.AttestationTTL())) {
						t.Fatal("expected recovery after NotFound and the full attestation lifetime")
					}
				})
			}
		}
	}
}
