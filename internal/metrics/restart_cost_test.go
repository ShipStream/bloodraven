package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRestartCostMetricsRegistered(t *testing.T) {
	reg := prometheus.NewRegistry()
	Register(reg)
	t.Cleanup(func() { DeleteRestartCostSite("rc-reg", "g", "iad") })

	ObserveOrderedUpdatePreflush("rc-reg", "g", "iad", PreflushOutcomeClean, 3*time.Second)
	ObserveMySQLShutdown("rc-reg", "g", "iad", ShutdownTriggerPodDeleted, ShutdownOutcomeClean, 4*time.Second, true)
	ObserveMySQLStartToReady("rc-reg", "g", "iad", 20*time.Second)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]bool{}
	for _, f := range families {
		got[f.GetName()] = true
	}
	for _, name := range []string{
		"bloodraven_ordered_update_preflushes_total",
		"bloodraven_ordered_update_preflush_duration_seconds",
		"bloodraven_mysql_shutdowns_total",
		"bloodraven_mysql_shutdown_duration_seconds",
		"bloodraven_mysql_start_to_ready_seconds",
	} {
		if !got[name] {
			t.Errorf("metric %s was not registered", name)
		}
	}
}

func TestObserveOrderedUpdatePreflushSkippedHasNoDuration(t *testing.T) {
	t.Cleanup(func() { DeleteRestartCostSite("rc-skip", "g", "iad") })

	ObserveOrderedUpdatePreflush("rc-skip", "g", "iad", PreflushOutcomeSkipped, time.Second)
	if v := testutil.ToFloat64(OrderedUpdatePreflushesTotal.WithLabelValues("rc-skip", "g", "iad", PreflushOutcomeSkipped)); v != 1 {
		t.Fatalf("skipped count = %v, want 1", v)
	}
	if n := histogramCount(t, OrderedUpdatePreflushDurationSeconds, "rc-skip", "g"); n != 0 {
		t.Fatalf("skipped observed a duration: count %d, want 0", n)
	}

	ObserveOrderedUpdatePreflush("rc-skip", "g", "iad", PreflushOutcomeTimeout, 120*time.Second)
	if n := histogramCount(t, OrderedUpdatePreflushDurationSeconds, "rc-skip", "g"); n != 1 {
		t.Fatalf("timeout duration count = %d, want 1", n)
	}
}

func TestInitAndDeleteRestartCostSeries(t *testing.T) {
	InitRestartCostSeries("rc-init", "g", "iad")
	InitRestartCostSeries("rc-init", "g", "pdx")
	t.Cleanup(func() {
		DeleteRestartCostSite("rc-init", "g", "iad")
		DeleteRestartCostSite("rc-init", "g", "pdx")
	})

	// 3 triggers x 3 alerted outcomes per site, all at zero.
	if got := testutil.CollectAndCount(MySQLShutdownsTotal, "bloodraven_mysql_shutdowns_total"); got < 18 {
		t.Fatalf("shutdown series after init = %d, want at least 18", got)
	}
	for _, trigger := range []string{ShutdownTriggerPodDeleted, ShutdownTriggerPodFailed, ShutdownTriggerContainerRestart} {
		for _, outcome := range []string{ShutdownOutcomeGraceExpired, ShutdownOutcomeKilled, ShutdownOutcomeOOMKilled} {
			if v := testutil.ToFloat64(MySQLShutdownsTotal.WithLabelValues("rc-init", "g", "iad", trigger, outcome)); v != 0 {
				t.Fatalf("%s/%s = %v, want 0", trigger, outcome, v)
			}
		}
	}
	if v := testutil.ToFloat64(OrderedUpdatePreflushesTotal.WithLabelValues("rc-init", "g", "iad", PreflushOutcomeTimeout)); v != 0 {
		t.Fatalf("preflush timeout = %v, want 0", v)
	}

	ObserveMySQLShutdown("rc-init", "g", "iad", ShutdownTriggerPodDeleted, ShutdownOutcomeClean, 2*time.Second, true)
	ObserveMySQLStartToReady("rc-init", "g", "iad", time.Second)
	ObserveOrderedUpdatePreflush("rc-init", "g", "iad", PreflushOutcomeClean, time.Second)

	// DeleteSiteGauges drops one site's restart-cost series and keeps the
	// other site's.
	DeleteSiteGauges("rc-init", "g", "iad")
	for _, c := range []struct {
		name string
		coll prometheus.Collector
	}{
		{"shutdowns", MySQLShutdownsTotal},
		{"shutdown duration", MySQLShutdownDurationSeconds},
		{"start to ready", MySQLStartToReadySeconds},
		{"preflushes", OrderedUpdatePreflushesTotal},
	} {
		if n := seriesWithLabel(t, c.coll, "site", "iad", "rc-init"); n != 0 {
			t.Errorf("%s: %d iad series left after DeleteSiteGauges", c.name, n)
		}
	}
	if n := seriesWithLabel(t, MySQLShutdownsTotal, "site", "pdx", "rc-init"); n != 9 {
		t.Errorf("pdx shutdown series = %d after deleting iad, want 9", n)
	}
	if n := histogramCount(t, OrderedUpdatePreflushDurationSeconds, "rc-init", "g"); n != 0 {
		t.Errorf("group pre-flush duration survived DeleteSiteGauges: count %d", n)
	}
}

// histogramCount returns the sample count of the namespace/group series
// of a histogram vec, 0 when the series does not exist.
func histogramCount(t *testing.T, h *prometheus.HistogramVec, namespace, group string) uint64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(h)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["namespace"] == namespace && labels["group"] == group {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

// seriesWithLabel counts the series of c in namespace whose label name
// has value.
func seriesWithLabel(t *testing.T, c prometheus.Collector, name, value, namespace string) int {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	n := 0
	for _, f := range families {
		for _, m := range f.GetMetric() {
			var ns, v string
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "namespace":
					ns = l.GetValue()
				case name:
					v = l.GetValue()
				}
			}
			if ns == namespace && v == value {
				n++
			}
		}
	}
	return n
}
