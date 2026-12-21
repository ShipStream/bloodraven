package controller

import "testing"

func TestMysqlDatabaseMaxConcurrentReconciles(t *testing.T) {
	for _, tc := range []struct {
		field, want int
	}{
		{0, mysqlDatabaseMaxConcurrentReconciles},
		{-3, mysqlDatabaseMaxConcurrentReconciles},
		{1, 1},
		{8, 8},
		{64, 64},
	} {
		r := &MysqlDatabaseReconciler{MaxConcurrentReconciles: tc.field}
		if got := r.maxConcurrentReconciles(); got != tc.want {
			t.Errorf("MaxConcurrentReconciles=%d: got %d workers, want %d", tc.field, got, tc.want)
		}
	}
	if mysqlDatabaseMaxConcurrentReconciles < MysqlDatabaseConcurrentReconcilesMin ||
		mysqlDatabaseMaxConcurrentReconciles > MysqlDatabaseConcurrentReconcilesMax {
		t.Fatalf("default %d outside the flag range %d-%d", mysqlDatabaseMaxConcurrentReconciles,
			MysqlDatabaseConcurrentReconcilesMin, MysqlDatabaseConcurrentReconcilesMax)
	}
}
