//go:build envtest

package controller

// MysqlDatabaseFailedRequeue lets envtests distinguish scheduled retries from early wakes.
const MysqlDatabaseFailedRequeue = mysqlDatabaseFailedRequeue
