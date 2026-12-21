package controller

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// N8: a settled record whose spec hash changes while its timing, peers,
// witnesses and legacyPossible stay as they are (an image bump) is
// re-settled: the new hash is recorded, and the INFO "lowered" line, which
// the log contract reserves for a lowered ceiling, is not logged; a DEBUG
// "re-settled" line is.
func TestSidecarTimingCeiling_ResettleOnHashChangeIsNotLowered(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, nil)
	f.r.Logger = slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	settled := ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")
	settled.SettledSpecHash = "a-hash-before-the-image-bump"
	live := getGroup(t, f.c, f.fg)
	live.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: settled}
	if err := f.c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	want := groupSpecHash(map[string]string{"dc1": f.hash("dc1"), "dc2": f.hash("dc2")})
	if rec := f.record(); rec.SettledSpecHash != want || rec.LeaseTimeout.Duration != 20*time.Second || rec.LegacyPossible {
		t.Fatalf("record %+v, want re-settled on hash %q with the same timing", rec, want)
	}
	out := f.logs.String()
	if n := strings.Count(out, "fence gate timing ceiling lowered"); n != 0 {
		t.Errorf("%d \"lowered\" lines for a re-settle that lowered nothing, want 0:\n%s", n, out)
	}
	if n := strings.Count(out, "fence gate timing ceiling re-settled"); n != 1 {
		t.Errorf("%d \"re-settled\" lines, want 1:\n%s", n, out)
	}
}

// N8 control: a settle that does lower the timing still logs "lowered".
func TestSidecarTimingCeiling_SettleThatLowersLogsLowered(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, nil)
	longer := ceilingRecord(time.Minute, 5*time.Second, 1, false, "dc1", "dc2")
	live := getGroup(t, f.c, f.fg)
	live.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: longer}
	if err := f.c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	if rec := f.record(); rec.LeaseTimeout.Duration != 20*time.Second {
		t.Fatalf("record %+v, want lowered to the spec's 20s", rec)
	}
	if n := strings.Count(f.logs.String(), "fence gate timing ceiling lowered"); n != 1 {
		t.Errorf("%d \"lowered\" lines, want 1:\n%s", n, f.logs.String())
	}
}

// Sol-8: a pod reported fence protocol 3 itself, then its own reports aged
// out of the gate's window (its sidecar cannot reach the operator) while
// the operator still hears it over SQL. That is no evidence of a legacy
// sidecar: the pod's incarnation runs a protocol 3 sidecar. legacyPossible
// must not be set again on it (it would turn the unproven deadline grants
// back on for a known modern pod).
func TestSidecarTimingCeiling_ModernPodWhoseReportsAgedOutIsNoLegacyEvidence(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	clk := f.tm.clock.(interface{ Advance(time.Duration) })
	// dc2's sidecar stops reaching the operator; its MySQL answers.
	for i := 0; i < 30; i++ {
		clk.Advance(5 * time.Second)
		now := f.tm.clock.Now()
		f.tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-lion-dc2-a"}, now, now)
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	}
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("a pod that reported fence protocol 3 itself set legacyPossible once its own reports aged out")
	}
}
