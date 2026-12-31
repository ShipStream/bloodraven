package doctorscripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
)

// fakeTriageKubectl answers the read-only calls triage.sh makes. The
// planned-failover fields come from $STATE files named after them (marker,
// cond, holdrun, phase, pfrun, outcome); `-o json` returns an empty object
// so the group "exists"; everything else is empty.
const fakeTriageKubectl = `#!/usr/bin/env bash
set -u
st() { [[ -f "$STATE/$1" ]] && cat "$STATE/$1"; return 0; }
for a in "$@"; do [[ "$a" == json ]] && { echo '{}'; exit 0; }; done
expr=$(printf '%s\n' "$@" | sed -n 's/^jsonpath=//p')
case "$expr" in
  *planned-failover-terminal*) st marker ;;
  *last-writer*) st writer ;;
  *'type=="AutomaticFailoverHeld"'*) st cond ;;
  '{.status.plannedFailoverHold.runID}{" reason="'*) h=$(st holdrun); [[ -n "$h" ]] && printf '%s reason=PromotionUnconfirmed a->b ambiguousSites=' "$h" ;;
  '{.status.plannedFailoverHold.runID}') st holdrun ;;
  '{.status.plannedFailover.phase}') st phase ;;
  '{.status.plannedFailover.runID}') st pfrun ;;
  '{.status.plannedFailover.result.outcome}') st outcome ;;
  '{.spec.idAssignment}') st idassign ;;
  '{range .items[*]}{.involvedObject.kind}'*) st failedcreate ;;
  '{.status.plannedFailover.admission.waitReason}') st wait ;;
  '{.status.updatePhase}') st updatephase ;;
  *'bloodraven\.shipstream\.io/site}'*) st rcpods ;;
  *'restarts={.restartCount}'*) st rclast ;;
  '{.spec.containers[*].name}') [[ -f "$STATE/rcpods" ]] && echo "mysql sidecar" ;;
  *'containerStatuses[?(@.name=="mysql")]'*) st mysqlexits ;;
esac
if [[ "${1:-}" == exec && -f "$STATE/rcpods" ]]; then
  [[ -f "$STATE/rcsqlfail" ]] && exit 1
  st rcsql
fi
exit 0
`

type triageCase struct {
	writer                                             string
	marker, cond, holdRun, phase, pfRun, outcome, wait string
	idAssignment, failedCreate                         string
	// mysqlExits is what the pods' mysql container exit query prints.
	mysqlExits string
	// The restart-cost block: rcPods lists "<pod> <site>" lines, rcLast is
	// the mysql container's restarts and last termination, rcSQL the
	// flush-settings query's answer (rcSQLFail fails it), updatePhase the
	// group's status.updatePhase.
	rcPods, rcLast, rcSQL, rcSQLFail, updatePhase string
}

func runTriage(t *testing.T, c triageCase, withJQ bool) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	state := filepath.Join(dir, "state")
	for _, d := range []string{bin, state} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(bin, "kubectl"), []byte(fakeTriageKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]string{"writer": c.writer, "marker": c.marker, "cond": c.cond, "holdrun": c.holdRun,
		"phase": c.phase, "pfrun": c.pfRun, "outcome": c.outcome, "wait": c.wait, "mysqlexits": c.mysqlExits,
		"idassign": c.idAssignment, "failedcreate": c.failedCreate,
		"rcpods": c.rcPods, "rclast": c.rcLast, "rcsql": c.rcSQL, "rcsqlfail": c.rcSQLFail, "updatephase": c.updatePhase} {
		if v == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(state, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	path := bin + ":" + os.Getenv("PATH")
	if !withJQ {
		// A PATH with only the tools the scripts need, and no jq: the marker
		// is parsed by the sed fallback.
		for _, tool := range []string{"bash", "sed", "grep", "awk", "tail", "dirname", "cat", "head", "tr"} {
			p, err := exec.LookPath(tool)
			if err != nil {
				t.Skipf("%s not on PATH", tool)
			}
			if err := os.Symlink(p, filepath.Join(bin, tool)); err != nil {
				t.Fatal(err)
			}
		}
		path = bin
	} else if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	_, file, _, _ := runtime.Caller(0)
	script := filepath.Join(filepath.Dir(file), "..", "..", ".agents", "skills", "bloodraven-doctor", "scripts", "triage.sh")
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not on PATH")
	}
	cmd := exec.Command(bash, script, "-n", "orders", "lion")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PATH="+path, "STATE="+state)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	return string(out)
}

func marker(runID string, outcome v1beta1.PlannedFailoverOutcome, reason v1beta1.PlannedFailoverReason) string {
	return controller.TerminalMarker{RunID: runID, Outcome: outcome, Reason: reason}.String()
}

// TestTriageReportsHolds pins that triage.sh reports the hold the operator
// enforces (controller.PlannedHoldFrom), including a hold carried only by a
// ManualRecoveryRequired terminal marker, with and without jq.
func TestTriageReportsHolds(t *testing.T) {
	mrr := marker("r1", v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, v1beta1.PlannedFailoverReasonPromotionUnconfirmed)
	for _, tc := range []struct {
		name    string
		c       triageCase
		want    []string
		notWant []string
	}{
		{
			name: "marker-only hold (status writes stalled)",
			c:    triageCase{marker: mrr, phase: "Promoting", pfRun: "r1"},
			want: []string{"🔴 AutomaticFailoverHeld: held by the terminal marker only", "run=r1",
				"acknowledge-planned-failover-hold=r1", "could not explain the result; automation is held: see playbook 38"},
		},
		{
			name:    "non-hold marker",
			c:       triageCase{marker: marker("r1", v1beta1.PlannedFailoverOutcomeSucceeded, ""), phase: "Publishing", pfRun: "r1"},
			notWant: []string{"🔴", "acknowledge-planned-failover-hold"},
		},
		{
			name:    "status record wins over another run's marker",
			c:       triageCase{marker: mrr, cond: "True PlannedFailoverManualRecoveryRequired", holdRun: "r2", phase: "Failed", pfRun: "r2", outcome: "ManualRecoveryRequired"},
			want:    []string{"plannedFailoverHold: run=r2", "acknowledge-planned-failover-hold=r2"},
			notWant: []string{"acknowledge-planned-failover-hold=r1", "terminal marker only"},
		},
		{
			name:    "condition-only hold stays nameless",
			c:       triageCase{marker: mrr, cond: "True PlannedFailoverManualRecoveryRequired"},
			want:    []string{"🔴 AutomaticFailoverHeld: True", "The condition names no run"},
			notWant: []string{"acknowledge-planned-failover-hold=r1"},
		},
		{
			// The operator's hold fails closed (parseHoldMarker), and
			// bloodraven_automatic_failover_held pages on such a marker.
			name: "hold marker of a newer schemaVersion still holds",
			c:    triageCase{marker: strings.Replace(mrr, `"schemaVersion":1`, `"schemaVersion":2`, 1), phase: "Promoting", pfRun: "r1"},
			want: []string{"🔴 AutomaticFailoverHeld: held by the terminal marker only", "run=r1",
				"unreadable marker", "acknowledge-planned-failover-hold=r1"},
		},
		{
			name:    "non-hold marker of a newer schemaVersion proves nothing",
			c:       triageCase{marker: strings.Replace(marker("r1", v1beta1.PlannedFailoverOutcomeSucceeded, ""), `"schemaVersion":1`, `"schemaVersion":2`, 1), phase: "Promoting", pfRun: "r1"},
			notWant: []string{"🔴", "acknowledge-planned-failover-hold"},
		},
		{
			name:    "malformed marker proves nothing",
			c:       triageCase{marker: `{"schemaVersion":1,"runID":"","outcome":"ManualRecoveryRequired"}`, phase: "Promoting", pfRun: "r1"},
			notWant: []string{"🔴", "acknowledge-planned-failover-hold"},
		},
		{
			name:    "a wait the marker ended is not diagnosed",
			c:       triageCase{marker: marker("r1", v1beta1.PlannedFailoverOutcomeNotStarted, v1beta1.PlannedFailoverReasonStatusStalled), phase: "Admitting", pfRun: "r1", wait: "PeerUnreadable"},
			notWant: []string{"Waiting because a PrimaryCandidate"},
		},
		{
			name: "a live wait is diagnosed",
			c:    triageCase{phase: "Admitting", pfRun: "r1", wait: "PeerUnreadable"},
			want: []string{"Waiting because a PrimaryCandidate"},
		},
	} {
		// Triage reports a hold exactly when the operator enforces one.
		fg := &v1beta1.MysqlFailoverGroup{}
		if tc.c.marker != "" {
			fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: tc.c.marker}
		}
		if tc.c.holdRun != "" {
			fg.Status.PlannedFailoverHold = &v1beta1.PlannedFailoverHold{RunID: tc.c.holdRun}
		}
		if strings.HasPrefix(tc.c.cond, "True") {
			fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue}}
		}
		operatorHolds := controller.PlannedHoldFrom(fg) != nil
		for _, withJQ := range []bool{true, false} {
			name := tc.name + map[bool]string{true: " (jq)", false: " (sed)"}[withJQ]
			t.Run(name, func(t *testing.T) {
				out := runTriage(t, tc.c, withJQ)
				if reported := strings.Contains(out, "🔴 AutomaticFailoverHeld"); reported != operatorHolds {
					t.Errorf("triage reports a hold: %v; the operator holds: %v\n%s", reported, operatorHolds, out)
				}
				for _, w := range tc.want {
					if !strings.Contains(out, w) {
						t.Errorf("output lacks %q:\n%s", w, out)
					}
				}
				for _, w := range tc.notWant {
					if strings.Contains(out, w) {
						t.Errorf("output contains %q:\n%s", w, out)
					}
				}
			})
		}
	}
}

// triage.sh reads the current status shape: the lastFailover record, the
// sites[].replication enum, the EncryptionAtRestReady condition and the
// backups' status.artifactStorage. Each rule matches only the new path, so
// a script still reading an old field prints nothing for it.
func TestTriageReadsCurrentStatusShape(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.lastFailover.time}*failover-sequence}",
		"2026-11-05T10:00:00Z|dc2|7|2026-11-05T10:00:00Z|dc2|7 2026-11-05T10:00:00Z dc2", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*Replication: {.replication}*", "Site: dc1\n  Replication: Lagging\n", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*EncryptionAtRestReady*", "True AllSitesSealed: all sites sealed", false)
	e.rule(t, "get mysqlbackups -n orders -l bloodraven.shipstream.io/failover-group=lion -o custom-columns=NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,POLICY:.spec.deletionPolicy,CLEANUP_START:.status.cleanupStartTime,LOCATION:.status.artifactStorage.location,BUCKET:*",
		"NAME   DELETING   LOCATION\nb1     <none>     s3://bucket/lion/b1\n", false)
	out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"Last Failover:       2026-11-05T10:00:00Z target=dc2",
		"Failover record:     status: 2026-11-05T10:00:00Z target=dc2 sequence=7; annotations: 2026-11-05T10:00:00Z target=dc2 sequence=7 2026-11-05T10:00:00Z dc2",
		"Replication: Lagging",
		"EncryptionAtRestReady: True AllSitesSealed",
		"s3://bucket/lion/b1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("triage output lacks %q:\n%s", want, out)
		}
	}
}

// A failover record that reached only the annotations (the status write
// failed) is shown, with its number, instead of "None".
func TestTriageShowsAnnotationOnlyFailoverRecord(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.lastFailover.time}*failover-sequence}",
		"|||2026-11-05T10:00:00Z|dc2|1 2026-11-05T10:00:00Z dc2", false)
	out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"Last Failover:       None",
		"Failover record:     status: none target=none sequence=none; annotations: 2026-11-05T10:00:00Z target=dc2 sequence=1 2026-11-05T10:00:00Z dc2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("triage output lacks %q:\n%s", want, out)
		}
	}
}

// TestTriageReportsAppliedGeneration pins that triage.sh compares
// status.observedGeneration with metadata.generation, and explains a
// Degraded=True/BootstrapFailed verdict.
func TestTriageReportsAppliedGeneration(t *testing.T) {
	const gap = "The topology manager has not applied the latest spec yet"
	for _, c := range []struct {
		name, spec, observed string
		wantGap              bool
	}{
		{name: "applied", spec: "7", observed: "7"},
		{name: "behind", spec: "8", observed: "7", wantGap: true},
		{name: "never applied", spec: "3", wantGap: true},
		{name: "no generation", observed: "2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.metadata.generation}", c.spec, false)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.observedGeneration}", c.observed, false)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*type==\"Degraded\"*",
				"True BootstrapFailed: Reclone into dc2 failed: clone_status has no new Completed row", false)
			out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
			if err != nil {
				t.Fatalf("triage.sh failed: %v\n%s", err, out)
			}
			observed := c.observed
			if observed == "" {
				observed = "none"
			}
			spec := c.spec
			if spec == "" {
				spec = "unavailable"
			}
			if want := "Spec generation:     " + spec + " (applied by the topology manager: " + observed + ")"; !strings.Contains(out, want) {
				t.Errorf("triage output lacks %q:\n%s", want, out)
			}
			if got := strings.Contains(out, gap); got != c.wantGap {
				t.Errorf("generation gap reported = %v, want %v:\n%s", got, c.wantGap, out)
			}
			if !strings.Contains(out, "The last clone (bootstrap, reclone or auto-clone) failed") {
				t.Errorf("triage output does not explain BootstrapFailed:\n%s", out)
			}
		})
	}
}

// TestTriageReportsPacedRollout pins that triage.sh prints the group's
// status.rollout record and says what each phase means for its pods, and
// prints nothing for a group without a record.
func TestTriageReportsPacedRollout(t *testing.T) {
	const rule = "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.rollout.phase}*"
	for _, c := range []struct {
		name, answer string
		want         []string
		absent       []string
	}{
		{
			name:   "stalled",
			answer: "Stalled reason=OrderedUpdateStalled renderer=0123456789abcdef message=Ordered update stalled: site dc2 was updated but its pod is not Ready",
			want: []string{
				"Paced rollout:       Stalled reason=OrderedUpdateStalled renderer=0123456789abcdef message=Ordered update stalled",
				"It keeps the rollout slot, so no other group is rolled: see playbook 50.",
			},
		},
		{
			name:   "halted behind another group",
			answer: "Pending reason=RolloutHalted renderer=0123456789abcdef message=the rollout is halted: the roll of orders/tiger stalled; this group keeps its pods",
			want: []string{
				"Paced rollout:       Pending reason=RolloutHalted",
				"The rollout is halted at the group named in the message.",
			},
		},
		{
			name:   "not stable",
			answer: "Pending reason=GroupNotStable renderer=0123456789abcdef message=the group is not stable (Restore); it is admitted once it is, and does not hold up other groups",
			want:   []string{"The group is passed over until it is stable"},
		},
		{
			name:   "waiting",
			answer: "Pending reason=WaitingForSlot renderer=0123456789abcdef message=orders/tiger holds the rollout slot",
			want:   []string{"The group waits for the rollout slot and keeps its old pods"},
		},
		{
			name:   "complete",
			answer: "Complete reason= renderer=0123456789abcdef message=",
			want:   []string{"Paced rollout:       Complete"},
			absent: []string{"playbook 50"},
		},
		{
			// kubectl prints the literals of the template for a missing field.
			name:   "no record",
			answer: " reason= renderer= message=",
			absent: []string{"Paced rollout:"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
			e.rule(t, rule, c.answer, false)
			out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
			if err != nil {
				t.Fatalf("triage.sh failed: %v\n%s", err, out)
			}
			for _, w := range c.want {
				if !strings.Contains(out, w) {
					t.Errorf("triage output lacks %q:\n%s", w, out)
				}
			}
			for _, w := range c.absent {
				if strings.Contains(out, w) {
					t.Errorf("triage output contains %q:\n%s", w, out)
				}
			}
		})
	}
}

// TestTriageReportsIDAssignment pins that triage.sh prints the group's
// spec.idAssignment and the pods OpenShift's SCC admission refused, with the
// playbook that explains them (57), and nothing about the SCC otherwise.
func TestTriageReportsIDAssignment(t *testing.T) {
	sccRefusal := `ReplicaSet/mysql-lion-iad-6d9f: Error creating: pods "mysql-lion-iad-6d9f-x" is forbidden: unable to validate against any security context constraint: [provider "restricted-v2": .containers[1].runAsUser: Invalid value: 999: must be in the ranges: [1000680000, 1000689999]]
Deployment/other: some unrelated FailedCreate
`
	for _, withJQ := range []bool{false, true} {
		out := runTriage(t, triageCase{}, withJQ)
		if !strings.Contains(out, "ID assignment:       Operator (unset)") || strings.Contains(out, "playbook 57") {
			t.Fatalf("unset idAssignment, no refusals:\n%s", out)
		}
		out = runTriage(t, triageCase{idAssignment: "Platform"}, withJQ)
		if !strings.Contains(out, "ID assignment:       Platform") {
			t.Fatalf("idAssignment Platform not reported:\n%s", out)
		}
		out = runTriage(t, triageCase{failedCreate: sccRefusal}, withJQ)
		if !strings.Contains(out, "refused by SecurityContextConstraints") || !strings.Contains(out, "playbook 57") ||
			!strings.Contains(out, "  ReplicaSet/mysql-lion-iad-6d9f: ") || strings.Contains(out, "Deployment/other") {
			t.Fatalf("SCC refusal not reported as expected:\n%s", out)
		}
	}
}

// TestTriageReportsSealedFirstBootRefusal pins that triage.sh shows the
// mysql container's exit and flags the launcher's sealed first-boot
// refusals (exit 78) with playbook 58, telling the recoverable reason from
// the one that needs the claim replaced.
func TestTriageReportsSealedFirstBootRefusal(t *testing.T) {
	const pod = "mysql-lion-dc2-abc"
	for _, tc := range []struct {
		name          string
		exits         string
		want, notWant []string
	}{
		{
			name:    "empty data directory",
			exits:   pod + " mysql exit: \n" + pod + " mysql last exit: 78 sealed-keyring-uninitialized-datadir: the data directory /var/lib/mysql is empty\n\n",
			want:    []string{pod + " mysql last exit: 78 sealed-keyring-uninitialized-datadir:", "🟢 Exit 78 sealed-keyring-uninitialized-datadir", "playbook 58"},
			notWant: []string{"🟠 Exit 78"},
		},
		{
			name:    "residue",
			exits:   pod + " mysql exit: 78 sealed-keyring-unusable-datadir: the data directory /var/lib/mysql has no mysql directory\n\n" + pod + " mysql last exit: \n",
			want:    []string{"🟠 Exit 78 sealed-keyring-unusable-datadir", "replace its claim"},
			notWant: []string{"🟢 Exit 78"},
		},
		{
			name:    "another exit",
			exits:   pod + " mysql exit: \n" + pod + " mysql last exit: 137 \n",
			want:    []string{pod + " mysql last exit: 137"},
			notWant: []string{"Exit 78", "playbook 58"},
		},
		{
			name:    "no exits",
			exits:   pod + " mysql exit: \n" + pod + " mysql last exit: \n",
			notWant: []string{"mysql container last exits"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exits := strings.ReplaceAll(tc.exits, `\n`, "\n")
			out := runTriage(t, triageCase{mysqlExits: exits}, false)
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("triage output lacks %q:\n%s", w, out)
				}
			}
			for _, w := range tc.notWant {
				if strings.Contains(out, w) {
					t.Errorf("triage output contains %q:\n%s", w, out)
				}
			}
		})
	}
}

// A promotion watermark the annotations name by reference is shown with
// the ConfigMap that holds it, found by the group's UID label and the
// set's digest. A missing ConfigMap, and one that is not the operator's own
// copy (not immutable, or not controlled by this group), are called out:
// both hold automatic promotion (PromotionWatermarkUnavailable). The
// ConfigMaps the group keeps are counted: the operator deletes none.
func TestTriageShowsPromotionWatermarkReference(t *testing.T) {
	const digest = "9f2c0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7"
	const otherDigest = "1111111111111111111111111111111111111111111111111111111111111111"
	const uid = "0b9d5d52-3f0e-4f2f-9d0a-6f1f0a3c7e11"
	const name = "lion-failover-watermark-5c1d2e3f4a5b6c7d8e9f0a1b"
	const ref = "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*promotion-gtid-executed-ref}"
	const record = "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.lastFailover.time}*failover-sequence}"
	const list = "get configmap -n orders -l bloodraven.shipstream.io/resource=failover-watermark,bloodraven.shipstream.io/failover-group-uid=" + uid + " -o jsonpath=*"
	older := "lion-failover-watermark-000000000000000000000000|" + otherDigest + "|true|" + uid + "\n"
	for _, c := range []struct {
		name       string
		refValue   string
		configMaps string
		want, deny []string
	}{
		{"ConfigMap present", "sha256:" + digest + " 181240 2026-11-05T10:00:00Z dc2", older + name + "|" + digest + "|true|" + uid + "\n",
			[]string{"Promotion watermark: by reference, 181240 bytes for the failover 2026-11-05T10:00:00Z dc2 (ConfigMap " + name + ")",
				"Watermark ConfigMaps: 2 kept for this group"},
			[]string{"cannot be read", "another failover", "not the operator's own copy"}},
		{"ConfigMap missing", "sha256:" + digest + " 181240 2026-11-05T10:00:00Z dc2", older,
			[]string{"(ConfigMap not found)", "holds the set sha256:" + digest, "PromotionWatermarkUnavailable", "Watermark ConfigMaps: 1 kept"},
			[]string{"not the operator's own copy"}},
		{"ConfigMap not immutable", "sha256:" + digest + " 181240 2026-11-05T10:00:00Z dc2", name + "|" + digest + "||" + uid + "\n",
			[]string{"ConfigMap " + name + " is not the operator's own copy (immutable=unset", "PromotionWatermarkUnavailable"}, []string{"cannot be read"}},
		{"ConfigMap controlled by another object", "sha256:" + digest + " 181240 2026-11-05T10:00:00Z dc2", name + "|" + digest + "|true|someone-else\n",
			[]string{"ConfigMap " + name + " is not the operator's own copy (immutable=true, controller owner uid=someone-else"}, []string{"cannot be read"}},
		{"reference of an earlier failover", "sha256:" + digest + " 181240 2026-11-04T10:00:00Z dc1", "",
			[]string{"names another failover than the annotations record"}, []string{"cannot be read", "Watermark ConfigMaps:"}},
		{"no reference", "", older, []string{"Watermark ConfigMaps: 1 kept"}, []string{"Promotion watermark:"}},
		{"no reference, no ConfigMaps", "", "", nil, []string{"Promotion watermark:", "Watermark ConfigMaps:"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
			e.rule(t, record, "|||2026-11-05T10:00:00Z|dc2|1 2026-11-05T10:00:00Z dc2", false)
			e.rule(t, ref, c.refValue, false)
			e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.metadata.uid}", uid, false)
			e.rule(t, list, c.configMaps, false)
			out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
			if err != nil {
				t.Fatalf("triage.sh failed: %v\n%s", err, out)
			}
			for _, want := range c.want {
				if !strings.Contains(out, want) {
					t.Errorf("triage output lacks %q:\n%s", want, out)
				}
			}
			for _, deny := range c.deny {
				if strings.Contains(out, deny) {
					t.Errorf("triage output has %q:\n%s", deny, out)
				}
			}
		})
	}
}

// TestTriageReportsAttributedCauses pins that triage.sh lists
// status.topologyProblems (#366), naming a cause of the whole group, and
// the standing clone failure from status.bootstrapFailure.
func TestTriageReportsAttributedCauses(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*topologyProblems*",
		"Degraded/SplitBrain@\nDegraded/ReplicationError@dc2\n", false)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath=*bootstrapFailure*",
		"dc2 (reclone, 2026-12-12T10:00:00Z): clone plugin error", false)
	out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"Attributed causes (status.topologyProblems",
		"  Degraded/SplitBrain@(group)",
		"  Degraded/ReplicationError@dc2",
		"Standing clone failure (status.bootstrapFailure, kept across operator restarts): dc2 (reclone, 2026-12-12T10:00:00Z): clone plugin error",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("triage output lacks %q:\n%s", want, out)
		}
	}
}

// TestTriageReportsTenantReceipts pins the tenant section of triage.sh: a
// Ready MysqlDatabase whose receipt (status.activeSite, status.verifiedTime)
// lags the group's active site or its last failover is listed as not yet
// verified, PrimaryNotVerified tenants are listed, tenants of other groups
// are not read, and a current tenant is not listed.
func TestTriageReportsTenantReceipts(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
	e.rule(t, `get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.activeSite}{"|"}{.status.lastFailover.time}`,
		"dc2|2026-12-14T10:00:00Z", false)
	// The jsonpath filter's brackets would be a glob bracket expression:
	// match around them.
	e.rule(t, `get mysqldatabases.shipstream.io -n orders -o jsonpath=*.spec.failoverGroupRef.name=="lion"*.status.verifiedTime}*`, strings.Join([]string{
		"current|Ready|DatabaseReconciled|dc2|2026-12-14T10:00:07Z",
		"old-site|Ready|DatabaseReconciled|dc1|2026-12-14T09:00:00Z",
		"before-failover|Ready|DatabaseReconciled|dc2|2026-12-14T09:59:59Z",
		"no-receipt|Ready|DatabaseReconciled|dc2|",
		"waiting|Pending|PrimaryNotVerified|dc1|2026-12-14T09:00:00Z",
		"refused|Failed|OwnerConflict||",
	}, "\n")+"\n", false)
	out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	section := out[strings.Index(out, "--- 10. Tenant Databases ---"):]
	for _, want := range []string{
		"MysqlDatabases: 6 (4 Ready)",
		"Pending/PrimaryNotVerified",
		"  waiting\n",
		"Ready but not yet verified on the active site dc2 (last failover 2026-12-14T10:00:00Z): 3",
		"  old-site activeSite=dc1 verifiedTime=2026-12-14T09:00:00Z",
		"  before-failover activeSite=dc2 verifiedTime=2026-12-14T09:59:59Z",
		"  no-receipt activeSite=dc2 verifiedTime=none",
		"playbook 59",
	} {
		if !strings.Contains(section, want) {
			t.Errorf("tenant section lacks %q:\n%s", want, section)
		}
	}
	for _, notWant := range []string{"  current ", "  refused"} {
		if strings.Contains(section, notWant) {
			t.Errorf("tenant section lists %q:\n%s", notWant, section)
		}
	}
}

// Without tenants on the group the section says so and lists nothing.
func TestTriageReportsNoTenants(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o json", "{}", false)
	out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
	if err != nil {
		t.Fatalf("triage.sh failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "--- 10. Tenant Databases ---\nNo MysqlDatabase on this group.") {
		t.Errorf("tenant section without tenants:\n%s", out)
	}
}

// TestTriageReportsRestartCost pins the restart-cost block: a site whose
// innodb_max_dirty_pages_pct is 0 while no ordered update runs is flagged
// (an interrupted pre-flush), the same during an update is not, a last
// exit of 137 is flagged, and a site whose settings cannot be read says so.
func TestTriageReportsRestartCost(t *testing.T) {
	const pods = "mysql-lion-dc1-abc dc1\n"
	const settled = "restarts=0 lastExit= reason= finishedAt="
	for _, tc := range []struct {
		name          string
		c             triageCase
		want, notWant []string
	}{
		{
			name: "pct 0 and no update",
			c:    triageCase{rcPods: pods, rcLast: settled, rcSQL: "0.000000\t0.000000\t2000\t2000\t81234\t524288\n"},
			want: []string{
				"mysql-lion-dc1-abc (site dc1): restarts=0",
				"innodb_max_dirty_pages_pct=0.000000 lwm=0.000000 innodb_io_capacity=2000 innodb_io_capacity_max=2000 dirty pages=81234 of 524288",
				"🟠 innodb_max_dirty_pages_pct is 0 and no ordered update runs",
			},
			notWant: []string{"lastExit=137", "could not be read"},
		},
		{
			name:    "pct 0 during an ordered update",
			c:       triageCase{rcPods: pods, rcLast: settled, rcSQL: "0\t0\t2000\t2000\t10\t524288\n", updatePhase: "UpdatingFollowers"},
			want:    []string{"is 0 during an ordered update (UpdatingFollowers)"},
			notWant: []string{"🟠 innodb_max_dirty_pages_pct is 0"},
		},
		{
			name:    "pct 90",
			c:       triageCase{rcPods: pods, rcLast: settled, rcSQL: "90.000000\t10.000000\t200\t2000\t1200\t524288\n"},
			want:    []string{"innodb_max_dirty_pages_pct=90.000000 lwm=10.000000 innodb_io_capacity=200"},
			notWant: []string{"innodb_max_dirty_pages_pct is 0", "🟠"},
		},
		{
			name: "last exit 137",
			c: triageCase{rcPods: pods, rcLast: "restarts=1 lastExit=137 reason=Error finishedAt=2026-12-01T12:00:00Z",
				rcSQL: "90\t10\t200\t2000\t1200\t524288\n"},
			want: []string{"restarts=1 lastExit=137 reason=Error", "🟠 mysql last exited 137 (SIGKILL)"},
		},
		{
			name:    "exec failure",
			c:       triageCase{rcPods: pods, rcLast: settled, rcSQLFail: "1"},
			want:    []string{"mysql-lion-dc1-abc (site dc1): restarts=0", "InnoDB flush settings: could not be read"},
			notWant: []string{"innodb_max_dirty_pages_pct="},
		},
		{
			name:    "no pods",
			c:       triageCase{},
			notWant: []string{"Restart cost"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := runTriage(t, tc.c, false)
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("triage output lacks %q:\n%s", w, out)
				}
			}
			for _, w := range tc.notWant {
				if strings.Contains(out, w) {
					t.Errorf("triage output contains %q:\n%s", w, out)
				}
			}
		})
	}
}

func TestTriageLastWriterGrants(t *testing.T) {
	c := triageCase{writer: `{"v":1,"site":"dc1","pods":[{"pod":"a"}],"grants":[{"site":"dc2","pod":"lost","by":"handoff"},{"site":"dc3","pod":"","by":"planned:r"}]}`}
	for _, jq := range []bool{true, false} {
		out := runTriage(t, c, jq)
		if !strings.Contains(out, "Unrecorded write grants") || !strings.Contains(out, "lost") || !strings.Contains(out, "planned:r") {
			t.Errorf("missing grant details (jq=%v)", jq)
		}
	}
}
