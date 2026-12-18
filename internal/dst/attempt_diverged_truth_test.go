package dst

import (
	"context"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/controller"
)

// TestAttemptDivergedInTruth pins the harness's own check behind the
// NonConvergence exemption of a candidate the operator holds for a reclone
// (review 3, opus F5): the operator's verdict excuses the site only when the
// model agrees that a restart on older data, after the attempt's marker was
// sent, left the candidate without the attempt's watermark. A resolution
// that wrongly called an intact candidate diverged is judged.
func TestAttemptDivergedInTruth(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	// setup returns a runner whose alpha a prepared marker names, sent in
	// poll 3 with alpha's executed set then as its watermark.
	setup := func(t *testing.T, mutate func(*controller.EmergencyAttempt)) (*trialRunner, *Cluster) {
		t.Helper()
		c, _, _ := ownLossCluster(t)
		r := &trialRunner{trial: Trial{HealAt: 100}, cluster: c}
		c.BeginPoll(3)
		before := truthOf(c, "alpha")
		m := preparedAttemptMarker("a1", "alpha", 7, at)
		m.Candidate.ServerUUID = before.ServerUUID
		m.Watermark, m.WatermarkKnown = before.Executed.String(), true
		if mutate != nil {
			mutate(&m)
		}
		if err := r.attemptStore().WriteAttempt(ctx, controller.AttemptStoreAnnotation, m); err != nil {
			t.Fatal(err)
		}
		return r, c
	}
	regress := func(t *testing.T, r *trialRunner, c *Cluster, poll int) {
		t.Helper()
		c.BeginPoll(poll)
		if !c.RegressSite("alpha", 2) {
			t.Fatal("the regress was not applied")
		}
		// What the harness records for an applied OpRegressSite.
		r.regressPolls = map[string]int{"alpha": poll}
	}

	t.Run("a regress after the marker: diverged", func(t *testing.T) {
		r, c := setup(t, nil)
		regress(t, r, c, 5)
		if !r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a candidate rolled back below its watermark after the marker was not found diverged")
		}
	})
	t.Run("an intact candidate: not diverged", func(t *testing.T) {
		r, c := setup(t, nil)
		c.BeginPoll(5)
		c.Tick()
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a candidate that holds its watermark was found diverged")
		}
	})
	t.Run("a regress that left the watermark held: not diverged", func(t *testing.T) {
		// The watermark is two transactions old: the regress rolls back
		// only what came after it.
		c, _, _ := ownLossCluster(t)
		r := &trialRunner{trial: Trial{HealAt: 100}, cluster: c}
		old := truthOf(c, "alpha")
		c.Tick()
		c.Tick()
		c.BeginPoll(3)
		m := preparedAttemptMarker("a1", "alpha", 7, at)
		m.Candidate.ServerUUID = old.ServerUUID
		m.Watermark, m.WatermarkKnown = old.Executed.String(), true
		if err := r.attemptStore().WriteAttempt(ctx, controller.AttemptStoreAnnotation, m); err != nil {
			t.Fatal(err)
		}
		regress(t, r, c, 5)
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a candidate that still holds its watermark was found diverged")
		}
	})
	t.Run("a regress before the marker was sent: not diverged", func(t *testing.T) {
		c, _, _ := ownLossCluster(t)
		r := &trialRunner{trial: Trial{HealAt: 100}, cluster: c}
		before := truthOf(c, "alpha")
		regress(t, r, c, 2)
		c.BeginPoll(3)
		m := preparedAttemptMarker("a1", "alpha", 7, at)
		m.Candidate.ServerUUID = before.ServerUUID
		m.Watermark, m.WatermarkKnown = before.Executed.String(), true
		if err := r.attemptStore().WriteAttempt(ctx, controller.AttemptStoreAnnotation, m); err != nil {
			t.Fatal(err)
		}
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a watermark the candidate never held after the marker was sent was taken as a divergence")
		}
	})
	t.Run("another server_uuid: not diverged", func(t *testing.T) {
		r, c := setup(t, func(m *controller.EmergencyAttempt) { m.Candidate.ServerUUID = "00000000-0000-0000-0000-0000000000ff" })
		regress(t, r, c, 5)
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a marker of another server was matched")
		}
	})
	t.Run("an unknown watermark: not diverged", func(t *testing.T) {
		r, c := setup(t, func(m *controller.EmergencyAttempt) { m.Watermark, m.WatermarkKnown = "", false })
		regress(t, r, c, 5)
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("a marker without a watermark was found diverged")
		}
	})
	t.Run("a marker of another site: not diverged", func(t *testing.T) {
		r, c := setup(t, func(m *controller.EmergencyAttempt) { m.Candidate.Site = "beta" })
		regress(t, r, c, 5)
		if r.attemptDivergedInTruth("alpha", truthOf(c, "alpha")) {
			t.Fatal("another site's marker was matched")
		}
	})
}
