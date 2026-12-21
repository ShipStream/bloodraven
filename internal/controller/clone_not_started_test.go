package controller

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// A clone whose session broke before CLONE INSTANCE was sent (F6: the
// clone session is one held connection, so a broken one fails the attempt
// instead of the pool sending the clone on an unprepared replacement) is
// not the connection drop that ends a clone, although its message says
// "bad connection": bootstrap must neither wait for a restart nor take the
// recipient's existing data for a clone's, but re-fence it and fail.
func TestRunBootstrap_CloneNotStartedIsNotAConnectionDrop(t *testing.T) {
	notStarted := fmt.Errorf("%w: prepare clone session (SET SESSION net_read_timeout = 3600): %w",
		mysql.ErrCloneNotStarted, driver.ErrBadConn)
	if isCloneConnectionDrop(fmt.Errorf("clone instance: %w", notStarted)) {
		t.Fatal("a clone that never started is classified as the post-clone connection drop")
	}
	if !isCloneConnectionDrop(fmt.Errorf("clone instance: %w", driver.ErrBadConn)) {
		t.Fatal("a bad connection during CLONE INSTANCE is no longer the expected drop")
	}

	const history = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-500"
	primary := &mockMySQL{readOnly: false, gtidExecuted: history}
	// The recipient already holds the donor's history, so nothing after
	// the clone would notice that it never ran.
	replica := &mockMySQL{readOnly: true, gtidExecuted: history, cloneErr: notStarted}
	tm, _, _ := newTestTopologyManagerWithBootstrap(primary, replica)

	err := tm.runBootstrap(context.Background(), primary, replica, "mysql-dc1", "dc2", false)
	if err == nil || !errors.Is(err, mysql.ErrCloneNotStarted) {
		t.Fatalf("runBootstrap = %v; want the clone-not-started error", err)
	}
	replica.mu.Lock()
	defer replica.mu.Unlock()
	if replica.changeSourceCalls != 0 {
		t.Fatal("replication was configured on a recipient that was never cloned")
	}
	if !replica.readOnly {
		t.Fatal("recipient was left unfenced after a clone that never started")
	}
}
