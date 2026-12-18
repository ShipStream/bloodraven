package doctorscripts

import (
	"os/exec"
	"strings"
	"testing"
)

// sidecar-probe.sh keyring summarizes the /keyring/status coverage flags.
// A flag the sidecar omitted (MySQL did not report it) is "not-reported",
// never false; a reported false stays false.
func TestSidecarProbeKeyringCoverageAbsentIsNotReported(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	for _, tc := range []struct {
		name, body, want string
	}{
		{
			name: "partial report",
			body: `{"enabled":true,"present":true,"coverage":{"systemTablespaceEncrypted":true,"unencryptedTablespaces":2,"redoLogEncrypted":false}}`,
			want: "coverage: systemTablespaceEncrypted=true redoLogEncrypted=false undoLogEncrypted=not-reported binlogEncrypted=not-reported unencryptedTablespaces=2",
		},
		{
			name: "no coverage block",
			body: `{"enabled":true,"present":false}`,
			want: "coverage: not reported (no coverage block)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0", false)
			e.rule(t, "get pod mysql-lion-dc1-0 -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-dc1-0 -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", "keyring")
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
			if strings.Contains(out, "undoLogEncrypted=false") {
				t.Errorf("an omitted flag was reported as false:\n%s", out)
			}
		})
	}
}

// sidecar-probe.sh keyring summarizes the InnoDB master key verdict
// (#175). A status without it is "unknown" from a sidecar that reports the
// verdict and "not-reported" from one that predates it, never false; a false verdict on a sealed site
// points at the repair, on an unsealed one at the seal gate.
func TestSidecarProbeKeyringInnoDBMasterKey(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	for _, tc := range []struct {
		name, body, want, reject string
	}{
		{
			name: "usable",
			body: `{"enabled":true,"present":true,"serverUUID":"uuid-a","innodbMasterKey":true,"component":{"readOnly":true}}`,
			want: "innodbMasterKey: true serverUUID=uuid-a\n",
		},
		{
			name:   "sealed without a key",
			body:   `{"enabled":true,"present":true,"serverUUID":"uuid-a","innodbMasterKey":false,"component":{"readOnly":true}}`,
			want:   "innodbMasterKey: false serverUUID=uuid-a (sealed without a usable InnoDB master key",
			reject: "not sealed until",
		},
		{
			name:   "held unsealed without a key",
			body:   `{"enabled":true,"present":true,"serverUUID":"uuid-a","innodbMasterKey":false,"component":{"readOnly":false}}`,
			want:   "innodbMasterKey: false serverUUID=uuid-a (not sealed until it has one",
			reject: "sealed without a usable",
		},
		{
			name:   "not reported",
			body:   `{"enabled":true,"present":true,"component":{"readOnly":true}}`,
			want:   "innodbMasterKey: not-reported serverUUID=not-reported\n",
			reject: "innodbMasterKey: false",
		},
		{
			// A current sidecar that cannot tell right now.
			name:   "reported unknown",
			body:   `{"enabled":true,"present":true,"innodbMasterKeyReported":true,"component":{"readOnly":false}}`,
			want:   "innodbMasterKey: unknown serverUUID=not-reported\n",
			reject: "innodbMasterKey: false",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0", false)
			e.rule(t, "get pod mysql-lion-dc1-0 -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-dc1-0 -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", "keyring")
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
			if tc.reject != "" && strings.Contains(out, tc.reject) {
				t.Errorf("output contains %q:\n%s", tc.reject, out)
			}
		})
	}
}

// sidecar-probe.sh archiver prints the raw /archiver/status and summarizes
// its tail block (#264). A status without the block (no scan has read the
// binlog index yet, or an older sidecar) is "not reported", never Drained.
func TestSidecarProbeArchiverTail(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	for _, tc := range []struct {
		name, body, want string
	}{
		{
			name: "blocked read-only site",
			body: `{"enabled":true,"primary":false,"backlogFiles":0,"tail":{"state":"Blocked","activeFile":"mysql-bin.000012","newestSealedFile":"mysql-bin.000011","pendingFiles":2,"reason":"this site's manifest holds no promotion record"}}`,
			want: "tail: state=Blocked activeFile=mysql-bin.000012 newestSealedFile=mysql-bin.000011 pendingFiles=2 reason=this site's manifest holds no promotion record\n",
		},
		{
			name: "drained with a single binlog",
			body: `{"enabled":true,"primary":true,"tail":{"state":"Drained","activeFile":"mysql-bin.000001","pendingFiles":0}}`,
			want: "tail: state=Drained activeFile=mysql-bin.000001 newestSealedFile=none pendingFiles=0\n",
		},
		{
			name: "no tail block",
			body: `{"enabled":true,"primary":false,"backlogFiles":0}`,
			want: "tail: not reported (no scan has read the binlog index yet, or the sidecar predates the tail block)",
		},
		{
			name: "archiver disabled",
			body: `{"enabled":false}`,
			want: "tail: not reported (no archiver runs on this pod)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0", false)
			e.rule(t, "get pod mysql-lion-dc1-0 -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-dc1-0 -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", "archiver")
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
			}
			if !strings.Contains(out, tc.body) {
				t.Errorf("output lacks the raw status:\n%s", out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
			if tc.name != "drained with a single binlog" && strings.Contains(out, "state=Drained") {
				t.Errorf("a status without a drained tail was summarized as Drained:\n%s", out)
			}
		})
	}
}

// sidecar-probe.sh archiver summarizes the divergence fields (#271):
// divergent rows a server cannot reissue are evidence, a reissuable set is
// the error that needs a reclone, and a status without a verdict is never
// summarized as "nothing reissuable".
func TestSidecarProbeArchiverDivergence(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	const none = "divergence: none\n"
	for _, tc := range []struct {
		name, body, want string
	}{
		{
			name: "evidence only",
			body: `{"enabled":true,"primary":false,"divergentRows":1,"quarantinedRows":0,"reissuableGtids":""}`,
			want: "divergence: divergentRows=1 recorded as evidence, nothing reissuable: no archiver action, restores across them need excludeGtids (playbooks 27 and 42)\n",
		},
		{
			name: "reissuable",
			body: `{"enabled":true,"primary":false,"divergentRows":1,"quarantinedRows":2,"reissuableGtids":"aaaaaaaa-0000-4000-8000-00000000000a:9-10","lastError":"site dc1: server_uuid ..."}`,
			want: "divergence: this server could reissue archived GTIDs aaaaaaaa-0000-4000-8000-00000000000a:9-10 (divergentRows=1 quarantinedRows=2): reclone the site before it is promoted, playbook 41\n",
		},
		{
			name: "clean",
			body: `{"enabled":true,"primary":true,"divergentRows":0,"quarantinedRows":0,"reissuableGtids":""}`,
			want: none,
		},
		{
			name: "quarantined rows, nothing reissuable",
			body: `{"enabled":true,"primary":true,"divergentRows":0,"quarantinedRows":3,"reissuableGtids":""}`,
			want: none,
		},
		{
			name: "rows without a verdict",
			body: `{"enabled":true,"primary":false,"divergentRows":2,"quarantinedRows":1}`,
			want: "divergence: divergentRows=2 quarantinedRows=1, reissue risk not evaluated (no audit verdict yet, or the sidecar predates reissuableGtids): playbook 41\n",
		},
		{
			name: "no rows and no verdict",
			body: `{"enabled":true,"primary":false}`,
			want: "divergence: none recorded, reissue risk not evaluated (no audit verdict yet, or the sidecar predates reissuableGtids)\n",
		},
		{
			name: "archiver disabled",
			body: `{"enabled":false}`,
			want: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0", false)
			e.rule(t, "get pod mysql-lion-dc1-0 -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-dc1-0 -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", "archiver")
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
			}
			if !strings.Contains(out, tc.body) {
				t.Errorf("output lacks the raw status:\n%s", out)
			}
			if tc.want == "" {
				if strings.Contains(out, "divergence:") {
					t.Errorf("a pod without an archiver got a divergence summary:\n%s", out)
				}
				return
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
			if tc.want != none && strings.Contains(out, none) {
				t.Errorf("a status with divergence or without a verdict was summarized as none:\n%s", out)
			}
		})
	}
}

// sidecar-probe.sh status summarizes /status's operatorReport (plans/final.md
// item 1): accepted, not accepted with the reason and the playbook, and
// absent as "not reported", never accepted.
func TestSidecarProbeStatusOperatorReport(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	for _, tc := range []struct {
		name, endpoint, body, want, never string
	}{
		{
			name: "accepted", endpoint: "status",
			body: `{"self_fenced":false,"operatorReport":{"accepted":true,"since":"2026-12-15T10:00:00Z"}}`,
			want: "operatorReport: accepted since 2026-12-15T10:00:00Z", never: "not accepted",
		},
		{
			name: "rejected", endpoint: "fencing",
			body:  `{"self_fenced":true,"operatorReport":{"accepted":false,"rejectReason":"unverifiable","since":"2026-12-15T10:00:00Z"}}`,
			want:  "operatorReport: not accepted (unverifiable) since 2026-12-15T10:00:00Z: its fence evidence does not count and its safety net stays fenced, playbook 63",
			never: "accepted since",
		},
		{
			name: "absent", endpoint: "status",
			body: `{"self_fenced":false}`,
			want: "operatorReport: not reported", never: "accepted since",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0", false)
			e.rule(t, "get pod mysql-lion-dc1-0 -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-dc1-0 -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", tc.endpoint)
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("output lacks %q:\n%s", tc.want, out)
			}
			if strings.Contains(out, tc.never) {
				t.Errorf("output has %q:\n%s", tc.never, out)
			}
		})
	}
}

// sidecar-probe.sh names each pod's site, so playbook 64 can read the
// emergency promotion attempt's candidate from its ping output
// (integration F12).
func TestSidecarProbeNamesEachPodsSite(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-0@dc1 mysql-lion-dc2-0@dc2 ", false)
	e.rule(t, "get pod mysql-lion-* -n orders -o jsonpath=*", "sidecar", false)
	e.rule(t, "exec -n orders mysql-lion-* -c sidecar -- wget *", `{"reachable":true}`, false)
	out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", "ping")
	if err != nil {
		t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
	}
	for _, want := range []string{"Pod: mysql-lion-dc1-0 (site dc1)", "Pod: mysql-lion-dc2-0 (site dc2)"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}
