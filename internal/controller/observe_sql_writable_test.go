package controller

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// V20: the ERROR "two pods of one site answered writable" names a second
// writer. A legitimate replacement (the old pod observed fenced, then its
// replacement promoted) is not one.

func observeLogged(t *testing.T) (*TopologyManager, *bytes.Buffer, func(pod string, writable bool)) {
	t.Helper()
	tm, _, _, clk := newGateTopologyManager(t)
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	read := func(pod string, writable bool) {
		clk.Advance(time.Second)
		now := clk.Now()
		tm.observeSQL("dc1", mysql.IdentityProbe{ReadOnly: !writable, SuperReadOnly: !writable, Hostname: pod}, now, now)
	}
	return tm, &logs, read
}

func TestObserveSQL_ReplacementAfterOldPodFencedNoError(t *testing.T) {
	_, logs, read := observeLogged(t)
	read("mysql-dc1-a", true)
	read("mysql-dc1-a", false) // the old pod fenced
	read("mysql-dc1-b", true)  // its replacement promoted
	if strings.Contains(logs.String(), "two pods of one site answered writable") {
		t.Fatalf("ERROR logged for a replacement after the old pod was observed fenced:\n%s", logs.String())
	}
}

func TestObserveSQL_TwoWritablePodsLogError(t *testing.T) {
	_, logs, read := observeLogged(t)
	read("mysql-dc1-a", true)
	read("mysql-dc1-b", true)
	if !strings.Contains(logs.String(), "two pods of one site answered writable") {
		t.Fatalf("no ERROR for two pods of dc1 answering writable:\n%s", logs.String())
	}
}
