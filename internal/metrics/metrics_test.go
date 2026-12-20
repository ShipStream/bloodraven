package metrics

import (
	"reflect"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestDeploymentMetricsContract(t *testing.T) {
	reg := prometheus.NewRegistry()
	Register(reg)
	groupKind := map[string]string{"group": "deploy-test", "kind": "migration"}
	tests := []struct {
		name    string
		gauge   *prometheus.GaugeVec
		counter *prometheus.CounterVec
		labels  map[string]string
	}{
		{"bloodraven_deploy_leases_active", DeployLeasesActive, nil, groupKind},
		{"bloodraven_deploy_lease_grants_total", nil, DeployLeaseGrantsTotal, map[string]string{"group": "deploy-test", "kind": "migration", "result": "granted"}},
		{"bloodraven_deploy_lease_expirations_total", nil, DeployLeaseExpirationsTotal, groupKind},
		{"bloodraven_deploy_lease_revocations_total", nil, DeployLeaseRevocationsTotal, map[string]string{"group": "deploy-test", "kind": "migration", "reason": "TopologyChanged"}},
		{"bloodraven_deploy_lease_age_seconds", DeployLeaseAgeSeconds, nil, groupKind},
		{"bloodraven_planned_failovers_deferred_total", nil, PlannedFailoversDeferredTotal, map[string]string{"group": "deploy-test", "reason": "DeploymentHold"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantType := dto.MetricType_COUNTER
			if tt.gauge != nil {
				wantType = dto.MetricType_GAUGE
				tt.gauge.With(tt.labels).Set(7)
				t.Cleanup(func() { tt.gauge.Delete(tt.labels) })
			} else {
				tt.counter.With(tt.labels).Add(7)
				t.Cleanup(func() { tt.counter.Delete(tt.labels) })
			}
			family := gatherOne(t, reg, tt.name)
			if family.GetType() != wantType || len(family.Metric) != 1 {
				t.Fatalf("family = %v, want one %s series", family, wantType)
			}
			m := family.Metric[0]
			if got := labelMap(m); !reflect.DeepEqual(got, tt.labels) {
				t.Fatalf("labels = %v, want %v", got, tt.labels)
			}
			value := m.GetCounter().GetValue()
			if tt.gauge != nil {
				value = m.GetGauge().GetValue()
			}
			if value != 7 {
				t.Fatalf("value = %v, want 7", value)
			}
		})
	}
}

// The planned-failover families are registered with the documented type
// and label names.
func TestPlannedFailoverMetricsContract(t *testing.T) {
	reg := prometheus.NewRegistry()
	Register(reg)
	tests := []struct {
		name     string
		wantType dto.MetricType
		seed     func()
		cleanup  func()
		labels   []string
	}{
		{"bloodraven_planned_failover_outcomes_total", dto.MetricType_COUNTER,
			func() { PlannedFailoverOutcomesTotal.WithLabelValues("rolled-back", "LagTimeout").Inc() },
			func() { PlannedFailoverOutcomesTotal.DeleteLabelValues("rolled-back", "LagTimeout") },
			[]string{"outcome", "reason"}},
		{"bloodraven_planned_failover_admission_wait_seconds", dto.MetricType_HISTOGRAM,
			func() { PlannedFailoverAdmissionWaitSeconds.WithLabelValues("pdx").Observe(1) },
			func() { PlannedFailoverAdmissionWaitSeconds.DeleteLabelValues("pdx") },
			[]string{"target_site"}},
		{"bloodraven_planned_failover_write_pause_seconds", dto.MetricType_HISTOGRAM,
			func() { PlannedFailoverWritePauseSeconds.WithLabelValues("pdx", "succeeded").Observe(1) },
			func() { PlannedFailoverWritePauseSeconds.DeleteLabelValues("pdx", "succeeded") },
			[]string{"target_site", "outcome"}},
		{"bloodraven_planned_failover_status_settlements_total", dto.MetricType_COUNTER,
			func() { PlannedFailoverStatusSettlementsTotal.WithLabelValues("committed").Inc() },
			func() { PlannedFailoverStatusSettlementsTotal.DeleteLabelValues("committed") },
			[]string{"outcome"}},
		{"bloodraven_planned_failover_watermark_mismatch_total", dto.MetricType_COUNTER,
			func() { PlannedFailoverWatermarkMismatchTotal.WithLabelValues("ns", "g").Inc() },
			func() { PlannedFailoverWatermarkMismatchTotal.DeleteLabelValues("ns", "g") },
			[]string{"namespace", "group"}},
		{"bloodraven_automatic_failover_held", dto.MetricType_GAUGE,
			func() { SetAutomaticFailoverHeld("ns", "g") },
			func() { DeleteAutomaticFailoverHeld("ns", "g") },
			[]string{"namespace", "group"}},
		{"bloodraven_planned_failover_source_left_fenced", dto.MetricType_GAUGE,
			func() { SetPlannedFailoverSourceLeftFenced("ns", "g", true) },
			func() { SetPlannedFailoverSourceLeftFenced("ns", "g", false) },
			[]string{"namespace", "group"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.seed()
			t.Cleanup(tt.cleanup)
			family := gatherOne(t, reg, tt.name)
			if family.GetType() != tt.wantType || len(family.Metric) != 1 {
				t.Fatalf("family = %v, want one %s series", family, tt.wantType)
			}
			var names []string
			for _, l := range family.Metric[0].Label {
				names = append(names, l.GetName())
			}
			want := append([]string(nil), tt.labels...)
			slices.Sort(want)
			if !reflect.DeepEqual(names, want) {
				t.Fatalf("labels = %v, want %v", names, want)
			}
		})
	}
}

// Deleting a group's planned-failover series removes its hold and
// watermark series and leaves other groups alone.
func TestDeletePlannedFailoverGroup(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(AutomaticFailoverHeld, PlannedFailoverWatermarkMismatchTotal, PlannedFailoverSourceLeftFenced)
	t.Cleanup(func() {
		DeletePlannedFailoverGroup("ns", "a")
		DeletePlannedFailoverGroup("ns", "b")
	})
	for _, g := range []string{"a", "b"} {
		SetAutomaticFailoverHeld("ns", g)
		PlannedFailoverWatermarkMismatchTotal.WithLabelValues("ns", g).Inc()
		SetPlannedFailoverSourceLeftFenced("ns", g, true)
	}
	DeletePlannedFailoverGroup("ns", "a")
	for _, family := range []string{"bloodraven_automatic_failover_held", "bloodraven_planned_failover_watermark_mismatch_total",
		"bloodraven_planned_failover_source_left_fenced"} {
		f := gatherOne(t, reg, family)
		if len(f.Metric) != 1 || labelMap(f.Metric[0])["group"] != "b" {
			t.Fatalf("%s after deleting group a = %v, want only group b", family, f.Metric)
		}
	}
}

func TestReplicationSourceStateSeparatesFailoverGroups(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(ReplicationSourceState)
	ReplicationSourceState.WithLabelValues("ns-a", "orders", "reader", "converged").Set(1)
	ReplicationSourceState.WithLabelValues("ns-b", "orders", "reader", "converged").Set(1)
	defer ReplicationSourceState.DeleteLabelValues("ns-a", "orders", "reader", "converged")
	defer ReplicationSourceState.DeleteLabelValues("ns-b", "orders", "reader", "converged")

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || len(families[0].Metric) != 2 {
		t.Fatalf("replication source series = %v, want two distinct group-scoped series", families)
	}
}

func TestRegisterIncludesMetrics(t *testing.T) {
	tests := []struct {
		name       string
		familyName string
		seed       func() func()
	}{
		{
			name: "restore duration", familyName: "bloodraven_restore_duration_seconds",
			seed: func() func() {
				labels := []string{"ns", "group", "init_from_backup", "iad"}
				RestoreDurationSeconds.WithLabelValues(labels...).Observe(1)
				return func() { RestoreDurationSeconds.DeleteLabelValues(labels...) }
			},
		},
		{
			name: "restore success", familyName: "bloodraven_restore_last_success_timestamp_seconds",
			seed: func() func() {
				labels := []string{"ns", "group", "init_from_backup", "iad"}
				RestoreLastSuccessTimestamp.WithLabelValues(labels...).Set(1)
				return func() { RestoreLastSuccessTimestamp.DeleteLabelValues(labels...) }
			},
		},
		{
			name: "restore source size", familyName: "bloodraven_restore_last_source_size_bytes",
			seed: func() func() {
				labels := []string{"ns", "group", "init_from_backup", "iad"}
				RestoreLastSourceSizeBytes.WithLabelValues(labels...).Set(1)
				return func() { RestoreLastSourceSizeBytes.DeleteLabelValues(labels...) }
			},
		},
		{
			name: "replication source state", familyName: "bloodraven_replication_source_state",
			seed: func() func() {
				labels := []string{"ns", "group", "reader", "converged"}
				ReplicationSourceState.WithLabelValues(labels...).Set(1)
				return func() { ReplicationSourceState.DeleteLabelValues(labels...) }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			Register(reg)
			cleanup := tt.seed()
			defer cleanup()

			families, err := reg.Gather()
			if err != nil {
				t.Fatalf("gather: %v", err)
			}
			for _, family := range families {
				if family.GetName() == tt.familyName {
					return
				}
			}
			t.Fatalf("metric %s was not registered", tt.familyName)
		})
	}
}

func TestKeyringMetricsUseNamespaceAndGroup(t *testing.T) {
	tests := []struct {
		family    string
		seed      func()
		cleanup   func()
		wantNames []string
	}{
		{
			family: "bloodraven_keyring_phase",
			seed: func() {
				KeyringPhase.WithLabelValues("ns", "g", "iad", "sealed").Set(1)
			},
			cleanup:   func() { KeyringPhase.DeleteLabelValues("ns", "g", "iad", "sealed") },
			wantNames: []string{"namespace", "group", "site", "phase"},
		},
		{
			family: "bloodraven_keyring_escrow_version",
			seed: func() {
				KeyringEscrowVersion.WithLabelValues("ns", "g", "iad").Set(2)
			},
			cleanup:   func() { KeyringEscrowVersion.DeleteLabelValues("ns", "g", "iad") },
			wantNames: []string{"namespace", "group", "site"},
		},
		{
			family: "bloodraven_keyring_escrow_pushes_total",
			seed: func() {
				KeyringEscrowPushesTotal.WithLabelValues("g", "iad", "success").Inc()
			},
			cleanup:   func() { KeyringEscrowPushesTotal.DeleteLabelValues("g", "iad", "success") },
			wantNames: []string{"group", "site", "outcome"},
		},
		{
			family: "bloodraven_keyring_rotations_total",
			seed: func() {
				KeyringRotationsTotal.WithLabelValues("g", "iad", "success").Inc()
			},
			cleanup:   func() { KeyringRotationsTotal.DeleteLabelValues("g", "iad", "success") },
			wantNames: []string{"group", "site", "outcome"},
		},
		{
			family: "bloodraven_keyring_innodb_master_key_creations_total",
			seed: func() {
				KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues("ns", "g", "iad", "success").Inc()
			},
			cleanup:   func() { KeyringInnoDBMasterKeyCreationsTotal.DeleteLabelValues("ns", "g", "iad", "success") },
			wantNames: []string{"namespace", "group", "site", "outcome"},
		},
		{
			family: "bloodraven_keyring_innodb_master_key_missing",
			seed: func() {
				KeyringInnoDBMasterKeyMissing.WithLabelValues("ns", "g", "iad").Set(1)
			},
			cleanup:   func() { KeyringInnoDBMasterKeyMissing.DeleteLabelValues("ns", "g", "iad") },
			wantNames: []string{"namespace", "group", "site"},
		},
		{
			family: "bloodraven_encryption_unencrypted_tablespaces",
			seed: func() {
				EncryptionCoverageGaps.WithLabelValues("ns", "g", "iad").Set(1)
			},
			cleanup:   func() { EncryptionCoverageGaps.DeleteLabelValues("ns", "g", "iad") },
			wantNames: []string{"namespace", "group", "site"},
		},
		{
			family: "bloodraven_encryption_coverage",
			seed: func() {
				EncryptionCoverageFlag.WithLabelValues("ns", "g", "iad", "redo_log").Set(1)
			},
			cleanup:   func() { EncryptionCoverageFlag.DeleteLabelValues("ns", "g", "iad", "redo_log") },
			wantNames: []string{"namespace", "group", "site", "aspect"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.family, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			Register(reg)
			tt.seed()
			t.Cleanup(tt.cleanup)
			got := gatherOne(t, reg, tt.family)
			if len(got.Metric) == 0 {
				t.Fatal("no series")
			}
			labels := labelMap(got.Metric[0])
			if len(labels) != len(tt.wantNames) {
				t.Fatalf("labels %v, want names %v", labels, tt.wantNames)
			}
			for _, name := range tt.wantNames {
				if _, ok := labels[name]; !ok {
					t.Fatalf("missing label %q in %v", name, labels)
				}
			}
		})
	}
}

func TestDeleteKeyringSiteMetricsPreservesActiveSites(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(KeyringPhase, KeyringEscrowVersion, EncryptionCoverageGaps, EncryptionCoverageFlag,
		KeyringInnoDBMasterKeyMissing, KeyringInnoDBMasterKeyCreationsTotal)
	for _, site := range []string{"active", "gone"} {
		KeyringPhase.WithLabelValues("namespace", "group", site, "sealed").Set(1)
		KeyringInnoDBMasterKeyMissing.WithLabelValues("namespace", "group", site).Set(1)
		KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues("namespace", "group", site, "success").Inc()
		KeyringEscrowVersion.WithLabelValues("namespace", "group", site).Set(2)
		EncryptionCoverageGaps.WithLabelValues("namespace", "group", site).Set(3)
		EncryptionCoverageFlag.WithLabelValues("namespace", "group", site, "redo_log").Set(1)
	}
	defer DeleteKeyringSiteMetrics("namespace", "group", "active")
	defer DeleteKeyringSiteMetrics("namespace", "group", "gone")

	DeleteKeyringSiteMetrics("namespace", "group", "gone")
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if len(family.Metric) != 1 {
			t.Fatalf("metric %s has %d series after cleanup, want one active series", family.GetName(), len(family.Metric))
		}
		for _, label := range family.Metric[0].Label {
			if label.GetName() == "site" && label.GetValue() != "active" {
				t.Fatalf("metric %s retained site %q", family.GetName(), label.GetValue())
			}
		}
	}
}

func TestSiteGaugeLabelSets(t *testing.T) {
	tests := []struct {
		name       string
		family     string
		seed       func()
		cleanup    func()
		wantNames  []string
		wantValues map[string]string
	}{
		{
			name:   "lag carries role for a reader",
			family: "bloodraven_replication_lag_seconds",
			seed: func() {
				ReplicationLag.WithLabelValues("warehouse", "orders", "reader", "read-only").Set(45)
			},
			cleanup: func() {
				DeleteReplicationGauges("warehouse", "orders", "reader")
			},
			wantNames: []string{"namespace", "group", "site", "role"},
			wantValues: map[string]string{
				"namespace": "warehouse", "group": "orders", "site": "reader", "role": "read-only",
			},
		},
		{
			name:   "lag carries role for a primary-candidate",
			family: "bloodraven_replication_lag_seconds",
			seed: func() {
				ReplicationLag.WithLabelValues("warehouse", "orders", "pdx", "primary-candidate").Set(12)
			},
			cleanup: func() {
				DeleteReplicationGauges("warehouse", "orders", "pdx")
			},
			wantNames: []string{"namespace", "group", "site", "role"},
			wantValues: map[string]string{
				"namespace": "warehouse", "group": "orders", "site": "pdx", "role": "primary-candidate",
			},
		},
		{
			name:   "running carries role and thread",
			family: "bloodraven_replication_running",
			seed: func() {
				ReplicationRunning.WithLabelValues("warehouse", "orders", "reader", "read-only", "io").Set(1)
			},
			cleanup: func() {
				DeleteReplicationGauges("warehouse", "orders", "reader")
			},
			wantNames: []string{"namespace", "group", "site", "role", "thread"},
			wantValues: map[string]string{
				"namespace": "warehouse", "group": "orders", "site": "reader", "role": "read-only", "thread": "io",
			},
		},
		{
			name:   "site state carries role",
			family: "bloodraven_site_state",
			seed: func() {
				SiteState.WithLabelValues("warehouse", "orders", "iad", "primary-candidate", "writable").Set(1)
			},
			cleanup: func() {
				DeleteSiteState("warehouse", "orders", "iad")
			},
			wantNames: []string{"namespace", "group", "site", "role", "state"},
			wantValues: map[string]string{
				"namespace": "warehouse", "group": "orders", "site": "iad", "role": "primary-candidate", "state": "writable",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			reg.MustRegister(ReplicationLag, ReplicationRunning, SiteState)
			tt.seed()
			t.Cleanup(tt.cleanup)

			got := gatherOne(t, reg, tt.family)
			if len(got.Metric) != 1 {
				t.Fatalf("series count = %d, want 1", len(got.Metric))
			}
			labels := labelMap(got.Metric[0])
			if len(labels) != len(tt.wantNames) {
				t.Fatalf("label names %v, want %v", labels, tt.wantNames)
			}
			for _, name := range tt.wantNames {
				if _, ok := labels[name]; !ok {
					t.Fatalf("missing label %q in %v", name, labels)
				}
			}
			for k, v := range tt.wantValues {
				if labels[k] != v {
					t.Fatalf("label %s = %q, want %q", k, labels[k], v)
				}
			}
		})
	}
}

func TestSiteGaugesSeparateFailoverGroups(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(ReplicationLag)
	ReplicationLag.WithLabelValues("ns-a", "orders", "reader", "read-only").Set(10)
	ReplicationLag.WithLabelValues("ns-b", "orders", "reader", "read-only").Set(20)
	t.Cleanup(func() {
		DeleteReplicationGauges("ns-a", "orders", "reader")
		DeleteReplicationGauges("ns-b", "orders", "reader")
	})

	got := gatherOne(t, reg, "bloodraven_replication_lag_seconds")
	if len(got.Metric) != 2 {
		t.Fatalf("series count = %d, want 2 distinct namespace-scoped series", len(got.Metric))
	}
}

func TestDeleteReplicationGaugesDropsOldRole(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(ReplicationLag, ReplicationRunning)
	ReplicationLag.WithLabelValues("ns", "g", "pdx", "disaster-recovery").Set(9)
	ReplicationRunning.WithLabelValues("ns", "g", "pdx", "disaster-recovery", "io").Set(1)
	ReplicationRunning.WithLabelValues("ns", "g", "pdx", "disaster-recovery", "sql").Set(1)
	t.Cleanup(func() { DeleteReplicationGauges("ns", "g", "pdx") })

	DeleteReplicationGauges("ns", "g", "pdx")
	ReplicationLag.WithLabelValues("ns", "g", "pdx", "read-only").Set(3)

	got := gatherOne(t, reg, "bloodraven_replication_lag_seconds")
	if len(got.Metric) != 1 {
		t.Fatalf("lag series after role change = %d, want 1", len(got.Metric))
	}
	labels := labelMap(got.Metric[0])
	if labels["role"] != "read-only" {
		t.Fatalf("role = %q, want read-only", labels["role"])
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() == "bloodraven_replication_running" && len(family.Metric) != 0 {
			t.Fatalf("running series after delete = %d, want 0", len(family.Metric))
		}
	}
}

func gatherOne(t *testing.T, reg *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric %s not gathered", name)
	return nil
}

func labelMap(m *dto.Metric) map[string]string {
	out := make(map[string]string, len(m.Label))
	for _, l := range m.Label {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

// The planned-failover histograms' top buckets reach the longest value the
// API allows, or histogram_quantile caps every longer one at the top bucket:
// the admission wait at the longest cooldown (failoverCooldown <= 24h), the
// write pause at maxLagWait (<= 1h) plus drainTimeout (<= 10m) and the
// fence, promotion and rollback deadlines.
func TestPlannedFailoverHistogramsCoverTheAPIBounds(t *testing.T) {
	top := func(h *prometheus.HistogramVec, labels ...string) float64 {
		t.Helper()
		var m dto.Metric
		if err := h.WithLabelValues(labels...).(prometheus.Metric).Write(&m); err != nil {
			t.Fatal(err)
		}
		b := m.GetHistogram().GetBucket()
		return b[len(b)-1].GetUpperBound()
	}
	defer PlannedFailoverAdmissionWaitSeconds.DeleteLabelValues("bucket-test")
	defer PlannedFailoverWritePauseSeconds.DeleteLabelValues("bucket-test", "succeeded")
	if got := top(PlannedFailoverAdmissionWaitSeconds, "bucket-test"); got < 24*3600 {
		t.Errorf("admission wait top bucket = %vs, want at least 24h", got)
	}
	if got := top(PlannedFailoverWritePauseSeconds, "bucket-test", "succeeded"); got < 3600+600+3*60 {
		t.Errorf("write pause top bucket = %vs, want at least 1h13m", got)
	}
}
