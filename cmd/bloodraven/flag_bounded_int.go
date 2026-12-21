package main

import (
	"flag"
	"fmt"
	"strconv"

	"github.com/shipstream/bloodraven/internal/controller"
)

// boundedIntFlag is an int flag that rejects values outside [min, max] at
// parse time, so the operator's ExitOnError flag set exits with code 2 before
// anything starts.
type boundedIntFlag struct {
	value, min, max int
}

func (f *boundedIntFlag) String() string {
	if f == nil {
		return ""
	}
	return strconv.Itoa(f.value)
}

func (f *boundedIntFlag) Set(s string) error {
	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("not an integer: %q", s)
	}
	if n < f.min || n > f.max {
		return fmt.Errorf("must be between %d and %d, got %d", f.min, f.max, n)
	}
	f.value = n
	return nil
}

// registerMysqlDatabaseConcurrencyFlag adds
// --mysqldatabase-max-concurrent-reconciles to fs.
func registerMysqlDatabaseConcurrencyFlag(fs *flag.FlagSet) *boundedIntFlag {
	f := &boundedIntFlag{
		value: controller.MysqlDatabaseConcurrentReconcilesDefault,
		min:   controller.MysqlDatabaseConcurrentReconcilesMin,
		max:   controller.MysqlDatabaseConcurrentReconcilesMax,
	}
	fs.Var(f, "mysqldatabase-max-concurrent-reconciles", fmt.Sprintf(
		"number of MysqlDatabase (tenant) CRs reconciled in parallel, %d-%d. More workers shorten a post-failover sweep that has to repair tenants but contend on MySQL's ACL lock on the active primary",
		f.min, f.max))
	return f
}
