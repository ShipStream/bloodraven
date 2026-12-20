package scenarios

import (
	"encoding/json"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// The fallback blanks status.activeSite by hand during an outage. The live
// status may already lack the key (the merge writes it omitempty), and a
// JSON patch test or remove of an absent path fails the whole patch with
// a 422 (V17).
func TestS84BlankActiveSiteOps(t *testing.T) {
	ops, err := s84BlankActiveSiteOps(v1beta1.MysqlFailoverGroupStatus{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 0 {
		t.Fatalf("absent activeSite: ops = %+v, want none", ops)
	}

	ops, err = s84BlankActiveSiteOps(v1beta1.MysqlFailoverGroupStatus{ActiveSite: s84Primary})
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || ops[0].Op != "remove" || ops[0].Path != "/status/activeSite" {
		t.Fatalf("present activeSite: ops = %+v, want exactly one remove of /status/activeSite", ops)
	}
	body, err := json.Marshal(ops)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), `[{"op":"remove","path":"/status/activeSite"}]`; got != want {
		t.Fatalf("patch body = %s, want %s (no test op, no value)", got, want)
	}
}
