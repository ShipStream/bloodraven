package doctorscripts

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The doctor's reads of the emergency failover fence gate (#394, #391):
// status.fenceGate, the operator's fence gate gauges, the active pod a
// sidecar holds, and the accounts read_only does not stop. Every read is
// read-only.

// mutatingKubectl matches a kubectl call that changes the cluster.
var mutatingKubectl = regexp.MustCompile(`^(patch|delete|apply|edit|create|replace|annotate|label|scale|rollout|cordon|drain|taint|set) `)

func assertReadOnly(t *testing.T, e ruleEnv) {
	t.Helper()
	for _, call := range kubectlCalls(t, e) {
		if mutatingKubectl.MatchString(call) {
			t.Errorf("a doctor script made a call that is not a read: %q", call)
		}
	}
}

// fenceGateMetrics is an operator /metrics body: this group's fence gate
// series and promotion session gauges (dc2's is discoverable), another
// group's, and unrelated series.
func fenceGateMetrics(armed, legacy, discoverable string) string {
	return `# HELP bloodraven_fence_gate_pod_proof_armed 1 while ...
# TYPE bloodraven_fence_gate_pod_proof_armed gauge
bloodraven_fence_gate_pod_proof_armed{fg="orders/lion"} ` + armed + `
bloodraven_fence_gate_pod_proof_armed{fg="orders/other"} 1
bloodraven_fence_gate_legacy_primary{fg="orders/lion"} ` + legacy + `
bloodraven_fence_gate_legacy_promotions_total{fg="orders/lion",path="deadline"} 1
bloodraven_failovers_total{target_site="dc2"} 3
bloodraven_promotion_session_discoverable{group="lion",namespace="orders",site="dc1"} 1
bloodraven_promotion_session_discoverable{group="lion",namespace="orders",site="dc2"} ` + discoverable + `
bloodraven_promotion_session_discoverable{group="other",namespace="orders",site="dc9"} 0
`
}

// fenceGateTriageRules answers triage.sh's fence gate reads.
func fenceGateTriageRules(t *testing.T, e ruleEnv, timing, failures, metrics, grants string) {
	t.Helper()
	const mfg = "get mysqlfailovergroups.shipstream.io lion -n orders -o "
	e.rule(t, mfg+"json", "{}", false)
	e.rule(t, mfg+"jsonpath=*fenceGate.lastPrimary.site*", "dc1|mysql-lion-dc1-7d9f-abcde|2026-12-14T10:00:00Z", false)
	e.rule(t, mfg+"jsonpath=*fenceGate.sidecarTiming.leaseTimeout*", timing, false)
	e.rule(t, mfg+"jsonpath=*unresolvedFenceFailures*", failures, false)
	e.rule(t, "get pods -A -l app.kubernetes.io/name=bloodraven -o jsonpath=*", "bloodraven/bloodraven-6c5d-xyz12 ", false)
	e.rule(t, "get --raw /api/v1/namespaces/bloodraven/pods/bloodraven-6c5d-xyz12:8080/proxy/metrics", metrics, false)
	e.rule(t, "get events -n orders --field-selector involvedObject.name=lion *",
		"2026-12-14T10:02:00Z   Warning   FailoverLegacyOldPrimaryUnproven   1   emergency failover from dc1 promoted dc2 without a lease proof\n", false)
	e.rule(t, "get pods -n orders -l app.kubernetes.io/name=mysql,app.kubernetes.io/instance=lion,bloodraven.shipstream.io/site=dc1 *", "mysql-lion-dc1-7d9f-abcde", false)
	e.rule(t, "get pod mysql-lion-dc1-7d9f-abcde -n orders -o jsonpath=*", "sidecar mysql", false)
	e.rule(t, "exec -n orders mysql-lion-dc1-7d9f-abcde -c mysql -- sh -c *", grants, false)
	e.rule(t, "exec *", "", true)
	e.rule(t, "get secret*", "", true)
}

// triage.sh prints status.fenceGate and this group's fence gate gauges,
// names the legacy window, the unresolved failures, a cold or unwitnessed
// gate, the gate's Events and the accounts holding SUPER or
// CONNECTION_ADMIN, and makes no change.
func TestTriageFenceGate(t *testing.T) {
	for _, tc := range []struct {
		name, timing, failures, metrics, grants string
		want, notWant                           []string
	}{
		{
			name:     "legacy window with a failure and an application SUPER account",
			timing:   "20s|5s|1|dc1 dc2|true||2026-12-14T09:00:00Z",
			failures: "dc1 pod=mysql-lion-dc1-old reportedAt=2026-12-14T10:01:00Z\n",
			metrics:  fenceGateMetrics("0", "1", "1"),
			grants:   "app@% SUPER\n",
			want: []string{
				"--- 2b. Emergency Failover Fence Gate ---",
				"Last primary (status.fenceGate.lastPrimary): site=dc1 pod=mysql-lion-dc1-7d9f-abcde observedAt=2026-12-14T10:00:00Z",
				"the operator re-asserts dc1 by itself",
				"Sidecar fence timing ceiling: leaseTimeout=20s peerCheckInterval=5s peers=1 witnessSites=dc1 dc2 legacyPossible=true settled=no",
				"A pod may still run a sidecar without the operator lease (v1.10.0 or older)",
				"Unresolved fence failures",
				"     dc1 pod=mysql-lion-dc1-old reportedAt=2026-12-14T10:01:00Z",
				`  bloodraven_fence_gate_legacy_primary{fg="orders/lion"} 1`,
				`  bloodraven_fence_gate_legacy_promotions_total{fg="orders/lion",path="deadline"} 1`,
				"Warning   FailoverLegacyOldPrimaryUnproven",
				"Accounts holding SUPER or CONNECTION_ADMIN on mysql-lion-dc1-7d9f-abcde (read_only does not stop them):",
				"  app@% SUPER",
			},
			notWant: []string{
				`fg="orders/other"`,
				"bloodraven_failovers_total",
				// The legacy gauge explains the unarmed pod proof.
				"Pod proof not armed",
				// Every site of this group keeps the promotion's tag; the
				// other group's does not.
				"Emergency promotion held",
				"dc9",
			},
		},
		{
			name:    "settled record, cold gate, clean grants",
			timing:  "20s|5s|1|dc1 dc2||0123456789abcdef|2026-12-14T09:00:00Z",
			metrics: fenceGateMetrics("0", "0", "0"),
			grants:  "",
			want: []string{
				"legacyPossible=false settled=yes",
				"Pod proof not armed: the operator started or changed leader within about a minute",
				"Accounts holding SUPER or CONNECTION_ADMIN: none besides root and MySQL's system accounts",
				`  bloodraven_promotion_session_discoverable{group="lion",namespace="orders",site="dc2"} 0`,
				"Emergency promotion held on site(s): dc2. The server keeps no connection attributes",
			},
			notWant: []string{"Unresolved fence failures", "A pod may still run a sidecar without the operator lease"},
		},
		{
			name:    "no record and no metrics",
			timing:  "",
			metrics: "",
			grants:  "",
			want: []string{
				"Sidecar fence timing ceiling: not recorded yet",
				"Fence gate metrics: unavailable",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			fenceGateTriageRules(t, e, tc.timing, tc.failures, tc.metrics, tc.grants)
			out, err := e.run(t, scriptPath("triage.sh"), "-n", "orders", "lion")
			if err != nil {
				t.Fatalf("triage.sh failed: %v\n%s", err, out)
			}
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
			assertReadOnly(t, e)
			assertNoSecretRead(t, e)
			// The grant check is one SELECT, and it is a read.
			for _, call := range kubectlCalls(t, e) {
				if strings.HasPrefix(call, "exec ") && strings.Contains(call, "mysql.global_grants") {
					if !strings.Contains(call, "SELECT CONCAT") || regexp.MustCompile(`(?i)\b(GRANT|REVOKE|SET|UPDATE|INSERT|DELETE|KILL)\b `).MatchString(strings.SplitN(call, "-e", 2)[1]) {
						t.Errorf("the grant check is not a plain SELECT: %q", call)
					}
				}
			}
		})
	}
}

// support-bundle.sh writes status.fenceGate and this group's fence gate
// series to fence-gate.txt, prefixed by the operator pod they came from.
func TestSupportBundleFenceGate(t *testing.T) {
	e := newRuleEnv(t)
	e.rule(t, "get mysqlfailovergroups.shipstream.io lion -n orders -o jsonpath={.status.fenceGate}",
		`{"lastPrimary":{"site":"dc1","pod":"mysql-lion-dc1-7d9f-abcde","observedAt":"2026-12-14T10:00:00Z"},"sidecarTiming":{"leaseTimeout":"20s","legacyPossible":true}}`, false)
	e.rule(t, "get pods -A -l app.kubernetes.io/name=bloodraven -o jsonpath=*", "bloodraven/bloodraven-6c5d-xyz12 ", false)
	e.rule(t, "get --raw /api/v1/namespaces/bloodraven/pods/bloodraven-6c5d-xyz12:8080/proxy/metrics", fenceGateMetrics("1", "1", "0"), false)
	e.rule(t, "exec *", "", true)
	e.rule(t, "get --raw *", "", true)
	out := filepath.Join(e.dir, "bundle.tar.gz")
	if log, err := e.run(t, scriptPath("support-bundle.sh"), "-n", "orders", "-o", out, "lion"); err != nil {
		t.Fatalf("support-bundle.sh failed: %v\n%s", err, log)
	}
	got := bundleFile(t, out, "fence-gate.txt")
	for _, want := range []string{
		`"legacyPossible":true`,
		`"pod":"mysql-lion-dc1-7d9f-abcde"`,
		`bloodraven/bloodraven-6c5d-xyz12 bloodraven_fence_gate_pod_proof_armed{fg="orders/lion"} 1`,
		`bloodraven/bloodraven-6c5d-xyz12 bloodraven_fence_gate_legacy_primary{fg="orders/lion"} 1`,
		`bloodraven/bloodraven-6c5d-xyz12 bloodraven_promotion_session_discoverable{group="lion",namespace="orders",site="dc2"} 0`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("fence-gate.txt lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, `fg="orders/other"`) || strings.Contains(got, `group="other"`) {
		t.Errorf("fence-gate.txt holds another group's series:\n%s", got)
	}
	assertReadOnly(t, e)
}

// sidecar-probe.sh peer and ping summarize the operator view a sidecar
// holds: the active site, the active pod and the demotion set, and say
// whether the probed pod is the active pod. A pod of the active site that
// is not the active pod is the one its sidecar keeps fenced.
func TestSidecarProbePeerViewActivePod(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not on PATH")
	}
	const view = `{"activeSite":"dc1","activePod":"mysql-lion-dc1-new","observedAt":"2026-12-14T10:00:00Z","demotes":[{"site":"dc2","token":"t1"}],"protocol":3}`
	for _, tc := range []struct {
		name, endpoint, body string
		want, notWant        []string
	}{
		{
			name:     "peer view naming the active pod",
			endpoint: "peer",
			body:     view,
			want: []string{
				"view: activeSite=dc1 activePod=mysql-lion-dc1-new demotes=dc2 protocol=3",
				"📍 Pod: mysql-lion-dc1-new",
				"this pod is the active pod",
				"this pod is on the active site but is not the active pod: its sidecar keeps it fenced (activePodMismatch)",
			},
		},
		{
			name:     "ping with the view",
			endpoint: "ping",
			body:     `{"protocol":3,"site":"dc1","operatorReachable":true,"view":` + view + `,"fence":{"state":"writable"}}`,
			want:     []string{"view: activeSite=dc1 activePod=mysql-lion-dc1-new demotes=dc2 protocol=3"},
		},
		{
			name:     "ping without a view",
			endpoint: "ping",
			body:     `{"protocol":3,"site":"dc1","operatorReachable":false,"fence":{"state":"fenced"}}`,
			want:     []string{"view: none (this sidecar holds no operator view)"},
			notWant:  []string{"activePod="},
		},
		{
			name:     "an operator before fence protocol 3",
			endpoint: "peer",
			body:     `{"activeSite":"dc1","observedAt":"2026-12-14T10:00:00Z"}`,
			want:     []string{"view: activeSite=dc1 activePod=(any pod of the site) demotes=(none) protocol=(none: an operator before fence protocol 3)"},
			notWant:  []string{"this pod is"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRuleEnv(t)
			e.rule(t, "get pods -n orders -l app.kubernetes.io/instance=lion -o jsonpath=*", "mysql-lion-dc1-old mysql-lion-dc1-new mysql-lion-dc2-0", false)
			e.rule(t, "get pod mysql-lion-* -n orders -o jsonpath=*", "sidecar", false)
			e.rule(t, "exec -n orders mysql-lion-* -c sidecar -- wget *", tc.body, false)
			out, err := e.run(t, scriptPath("sidecar-probe.sh"), "-n", "orders", "lion", tc.endpoint)
			if err != nil {
				t.Fatalf("sidecar-probe.sh failed: %v\n%s", err, out)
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
			// The pod of another site is neither the active pod nor fenced
			// for it.
			if tc.endpoint == "peer" && strings.Contains(tc.body, "activePod") {
				dc2 := out[strings.Index(out, "📍 Pod: mysql-lion-dc2-0"):]
				if strings.Contains(dc2, "this pod is") {
					t.Errorf("a pod of another site was judged against the active pod:\n%s", dc2)
				}
			}
			assertReadOnly(t, e)
		})
	}
}
