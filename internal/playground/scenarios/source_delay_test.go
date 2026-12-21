package scenarios

import (
	"context"
	"errors"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// scriptedExec records statements and fails the CHANGE with the given
// errors in turn (nil once they run out).
type scriptedExec struct {
	stmts      []string
	changeErrs []error
}

func (s *scriptedExec) exec(_ context.Context, query string, _ ...any) (int64, error) {
	s.stmts = append(s.stmts, query)
	if strings.HasPrefix(query, "CHANGE REPLICATION SOURCE") && len(s.changeErrs) > 0 {
		err := s.changeErrs[0]
		s.changeErrs = s.changeErrs[1:]
		return 0, err
	}
	return 0, nil
}

var errSQLThreadRunning = &mysqldriver.MySQLError{Number: mysqlErrReplicaSQLThreadRunning, Message: "This operation cannot be performed with a running replica sql thread"}

// TestApplySourceDelayRetriesWhenTheOperatorRestartedReplication pins CI
// run 49599352337 (scenario 63): the operator's source convergence
// restarted the target's replication between STOP REPLICA and the CHANGE,
// which then failed with ERROR 3085. The stop and the change are retried
// as a unit, and replication is started once at the end.
func TestApplySourceDelayRetriesWhenTheOperatorRestartedReplication(t *testing.T) {
	s := &scriptedExec{changeErrs: []error{errSQLThreadRunning}}
	if err := applySourceDelay(context.Background(), s.exec, 600); err != nil {
		t.Fatalf("a restart between STOP and CHANGE must be retried: %v", err)
	}
	want := []string{
		"STOP REPLICA", "CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 600",
		"STOP REPLICA", "CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 600",
		"START REPLICA",
	}
	if strings.Join(s.stmts, "|") != strings.Join(want, "|") {
		t.Fatalf("statements:\n got %q\nwant %q", s.stmts, want)
	}
}

func TestApplySourceDelayFailsOnOtherErrorsAndPersistentRestarts(t *testing.T) {
	other := errors.New("connection refused")
	s := &scriptedExec{changeErrs: []error{other}}
	if err := applySourceDelay(context.Background(), s.exec, 600); !errors.Is(err, other) {
		t.Fatalf("another error must fail at once, got %v", err)
	}
	if len(s.stmts) != 2 {
		t.Fatalf("no retry and no START after another error: %q", s.stmts)
	}

	var always []error
	for i := 0; i < sourceDelayAttempts; i++ {
		always = append(always, errSQLThreadRunning)
	}
	s = &scriptedExec{changeErrs: always}
	err := applySourceDelay(context.Background(), s.exec, 600)
	if err == nil || !strings.Contains(err.Error(), "kept restarting") {
		t.Fatalf("a 3085 on every attempt must fail, got %v", err)
	}
	if got := strings.Count(strings.Join(s.stmts, "|"), "STOP REPLICA"); got != sourceDelayAttempts {
		t.Fatalf("attempts = %d, want %d", got, sourceDelayAttempts)
	}
	for _, q := range s.stmts {
		if q == "START REPLICA" {
			t.Fatal("START REPLICA must not run after the change failed")
		}
	}
}

func TestApplySourceDelayOnce(t *testing.T) {
	s := &scriptedExec{}
	if err := applySourceDelay(context.Background(), s.exec, 0); err != nil {
		t.Fatal(err)
	}
	want := "STOP REPLICA|CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 0|START REPLICA"
	if got := strings.Join(s.stmts, "|"); got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
