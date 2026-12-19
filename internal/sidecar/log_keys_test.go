package sidecar

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/util"
)

// productionSidecarLogger is the logger cmd/sidecar hands the sidecar: the
// JSON logger with the pod name on every line.
func productionSidecarLogger(w io.Writer, pod string) *slog.Logger {
	return util.NewJSONLogger(w, slog.LevelDebug).With("pod", pod)
}

// topLevelKeyCounts counts each top-level key of one JSON log line. A plain
// json.Unmarshal into a map keeps only the last of two equal keys, so it
// cannot see a duplicate.
func topLevelKeyCounts(t *testing.T, line string) map[string]int {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(line))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("log line %q is not a JSON object (%v)", line, err)
	}
	counts := make(map[string]int)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		key, ok := tok.(string)
		if !ok {
			t.Fatalf("log line %q: key %v is not a string", line, tok)
		}
		counts[key]++
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatalf("log line %q: value of %q: %v", line, key, err)
		}
	}
	return counts
}

// V29: the sidecar's logger already carries pod (cmd/sidecar), so a line
// that adds it again carries the key twice, and a log pipeline keeps either
// value. Every line of the sidecar's pod-naming paths carries each key once,
// and pod is the logger's.
func TestSidecarLogs_NoDuplicatePodKey(t *testing.T) {
	wantMsgs := map[string]bool{
		"SELF-FENCING: the operator names another pod of this site active, setting super_read_only=ON": false,
		stayFencedForOtherPod: false,
	}
	check := func(name string, logs *lockedLogBuffer) {
		t.Helper()
		logs.mu.Lock()
		out := logs.buf.String()
		logs.mu.Unlock()
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line == "" {
				continue
			}
			for key, n := range topLevelKeyCounts(t, line) {
				if n > 1 {
					t.Errorf("%s: key %q appears %d times in %s", name, key, n, line)
				}
			}
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			msg, _ := rec["msg"].(string)
			if _, tracked := wantMsgs[msg]; tracked {
				wantMsgs[msg] = true
				if rec["pod"] != testPod {
					t.Errorf("%s: %q carries pod %v, want %q", name, msg, rec["pod"], testPod)
				}
			}
		}
	}

	// The monitor's activePodMismatch self-fence.
	mismatch := newPodRig(t)
	mismatchLogs := &lockedLogBuffer{}
	mismatch.fm.logger = productionSidecarLogger(mismatchLogs, testPod)
	mismatch.setOperator(activePodIs("iad", otherIadPod))
	mismatch.tick()
	if !mismatch.db.superReadOnly {
		t.Fatal("setup: the pod the operator does not name was not fenced")
	}
	check("monitor self-fence", mismatchLogs)

	// The monitor's deferred safety net, on the tick's answer and on the
	// re-check of the cache under the write lock.
	deferred := newPodRig(t)
	deferredLogs := &lockedLogBuffer{}
	deferred.fm.logger = productionSidecarLogger(deferredLogs, testPod)
	deferred.db.readOnly, deferred.db.superReadOnly = true, true
	deferred.fm.WithSafetyNet(deferred.db).ArmSafetyNet()
	deferred.setOperator(activePodIs("iad", otherIadPod))
	deferred.tick()
	deferred.fm.WithSafetyNet(deferred.db).ArmSafetyNet()
	deferred.fm.operatorAnswered, deferred.fm.operatorActiveSite, deferred.fm.operatorActivePod = true, "iad", testPod
	deferred.fm.operatorAccepted = true
	deferred.fm.operatorDemotes = nil
	deferred.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", ActivePod: otherIadPod, Protocol: FenceProtocol, ObservedAt: deferred.clk.Now()})
	deferred.fm.resolveSafetyNet(context.Background(), true)
	if deferred.db.clears != 0 {
		t.Fatal("setup: the deferred safety net cleared for another pod")
	}
	check("deferred safety net", deferredLogs)

	// The startup safety net.
	op := newStartupOperator(t, *activePodIs("iad", otherIadPod))
	startupLogs := &lockedLogBuffer{}
	mock := &mockMysqlQuerier{connectable: true}
	srv := NewServer(mock, ":0", productionSidecarLogger(startupLogs, testPod))
	srv.SetTopology(&TopologyCache{})
	srv.RunSafetyNet(context.Background(), startupConfig(op, testPod))
	if mock.clearReadOnlyCalled {
		t.Fatal("setup: the startup safety net cleared for another pod")
	}
	check("startup safety net", startupLogs)

	for msg, seen := range wantMsgs {
		if !seen {
			t.Errorf("no %q line was logged", msg)
		}
	}
}
