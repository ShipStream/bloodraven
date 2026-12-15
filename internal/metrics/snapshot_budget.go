package metrics

import "github.com/prometheus/client_golang/prometheus"

// MysqlDatabaseSnapshotBudgetBytes is the operator process's tenant
// verification snapshot memory budget by kind: limit (the budget),
// used (bytes every snapshot held or being read has charged now) and peak
// (the most used has been since the process started). One budget per
// operator process, so the series carry no group label.
var MysqlDatabaseSnapshotBudgetBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_mysqldatabase_snapshot_budget_bytes",
	Help: "Tenant verification snapshot memory budget of this operator process by kind: limit, used (charged now) and peak (most charged at once since start).",
}, []string{"kind"})

// MysqlDatabaseSnapshotBudgetRefusalsTotal counts snapshot reads the budget
// refused by kind: contention (other groups' snapshots held the budget;
// the group retries on its back-off and its tenants wait) or intrinsic (the
// group's snapshot alone exceeds the budget; its tenants take the full
// apply, as for a row cap).
var MysqlDatabaseSnapshotBudgetRefusalsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_mysqldatabase_snapshot_budget_refusals_total",
	Help: "Tenant verification snapshot reads refused by the memory budget per group by kind: contention (retried, tenants wait) or intrinsic (the snapshot alone exceeds the budget; full apply).",
}, []string{"namespace", "group", "kind"})

// Snapshot budget refusal kinds (the kind label; not a reason label,
// whose values are api/v1beta1 reason constants).
const (
	SnapshotBudgetRefusalContention = "contention"
	SnapshotBudgetRefusalIntrinsic  = "intrinsic"
)

func registerSnapshotBudgetMetrics(reg prometheus.Registerer) {
	reg.MustRegister(MysqlDatabaseSnapshotBudgetBytes, MysqlDatabaseSnapshotBudgetRefusalsTotal)
}

// SetMysqlDatabaseSnapshotBudget records the budget's limit, the bytes
// charged now and the peak.
func SetMysqlDatabaseSnapshotBudget(limit, used, peak int64) {
	MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("limit").Set(float64(limit))
	MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("used").Set(float64(used))
	MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("peak").Set(float64(peak))
}
