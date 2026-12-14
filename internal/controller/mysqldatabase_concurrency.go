package controller

// Bounds of --mysqldatabase-max-concurrent-reconciles. Each worker holds one
// admin connection to the active primary while it reconciles, and repair-heavy
// sweeps contend on MySQL's ACL lock, so the range stays small.
// The default is the reconciler's own default for a zero
// MaxConcurrentReconciles.
const (
	MysqlDatabaseConcurrentReconcilesMin     = 1
	MysqlDatabaseConcurrentReconcilesMax     = 64
	MysqlDatabaseConcurrentReconcilesDefault = mysqlDatabaseMaxConcurrentReconciles
)

// maxConcurrentReconciles returns the configured worker count, or the default
// (mysqlDatabaseMaxConcurrentReconciles) when the field is zero.
func (r *MysqlDatabaseReconciler) maxConcurrentReconciles() int {
	if r.MaxConcurrentReconciles <= 0 {
		return mysqlDatabaseMaxConcurrentReconciles
	}
	return r.MaxConcurrentReconciles
}
