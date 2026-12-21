package apiregistry

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const (
	legacyTokensAllowStart = "bloodraven:allow-legacy-tokens:start"
	legacyTokensAllowEnd   = "bloodraven:allow-legacy-tokens:end"
)

// obsoleteFieldNames are the renamed/removed v1alpha1/pre-v1.8.0 field names
// from proposals/20-api-v1beta1.md section 3.4, matched case-sensitively only
// as YAML/JSON keys (<name>:) or dotted path segments (.<name>).
var obsoleteFieldNames = []string{
	"groupRef",
	"operatorSecret",
	"appSecret",
	"readOnlySecret",
	"monitorSecret",
	"backupSecret",
	"credentialsSecret",
	"passphraseSecret",
	"mysqlBackupRef",
	"lbIP",
	"sourceSiteOverride",
	"sidecarImage",
	"sidecarResources",
	"stopDatetime",
	"maxMemoryMb",
	"escrowTimeoutSeconds",
	"initialBackoffSeconds",
	"maxBackoffSeconds",
	"bloodravenAddress",
	"s3Endpoint",
	"s3UseHTTPS",
	"minRows",
	"maxDurationSeconds",
	"resultRow",
	"durationMs",
	"lastFailoverTarget",
	"lastScanAt",
	"unsealedSince",
	"lastSeen",
	"binlogFile",
	"binlogPos",
	"encryptionAlgorithm",
	"maxAgeDays",
	"minKeep",
	"maxFailedKeep",
	"keepSuccessful",
	"keepFailures",
	"resetProgress",
	"triggeredBy",
	"replayedThroughBinlog",
	"allowUnverifiedCrossSite",
	"pitrPartial",
	"pitrCrossSiteUnverified",
	"materializedFailoverGroup",
}

// obsoleteScopedFieldPaths catches obsolete fields whose bare name is shared
// with a valid non-Bloodraven or unrelated identifier (cert-manager's
// Certificate.spec.issuerRef, MysqlBackup.spec.retentionPolicy, Vue animation
// state requestedAt, English prose "not replicating:").
var obsoleteScopedFieldPaths = []*regexp.Regexp{
	regexp.MustCompile(`\.tls\.issuerRef\b`),
	regexp.MustCompile(`\.restoreReclones\.requestedAt\b`),
	regexp.MustCompile(`(?:profiles\[\]|verification)\.retentionPolicy\b`),
	regexp.MustCompile(`\.replicating\b`),
	regexp.MustCompile(`(?:^|[\s{\[,` + "`" + `])"?replicating"?\s*:\s*(?:true|false)\b`),
}

// obsoleteMetadataKeyRe matches exact pre-v1.7.0 metadata keys. The scanner
// verifies that the match is not preceded by a DNS-label character or '.',
// so bloodraven.shipstream.io/* and shipstream.io/v1alpha1 never match.
var obsoleteMetadataKeyRe = regexp.MustCompile(
	`shipstream\.io/(?:role|site|failover-group|healthy|graceful-shutdown|db-readonly[a-z0-9-]*|dragonfly-role|dragonfly-traffic|mysqlbackup|backup-profile|backup-schedule|resource|backup-encrypted|keyring-version|keyring-digest|encryption-status-fence|backup-attempt|backup-retry-of|backup-retry-root|backup-retry-root-uid|verification-backup)\b` +
		`|hold\.(?:verification|restore)\.shipstream\.io/` +
		`|bloodraven\.shipstream\.io/(?:dragonfly-snapshot-upgrade|encryption-adopt)\b`,
)

// obsoleteCREnumRe matches obsolete CR enum values in YAML/JSON field syntax
// (not PromQL label selectors like {role="primary-candidate"} or
// {state="writable"}, and not TypeScript UI state literals like state: 'writable'),
// plus obsolete label-value spellings and dr-only.
var obsoleteCREnumRe = regexp.MustCompile(
	`(?:\brole\s*:\s*"?|"role"\s*:\s*")(?:primary-candidate|dr-only|read-only)\b` +
		`|(?:\bstate\s*:\s*"?|"state"\s*:\s*")(?:writable|read-only|unreachable)\b` +
		`|(?:\bmode\s*:\s*"?|"mode"\s*:\s*")(?:timestamp|latest|none)\b` +
		`|(?:\bonSyncTimeout\s*:\s*"?|"onSyncTimeout"\s*:\s*")(?:proceed|fail)\b` +
		`|(?:\bonCooldown\s*:\s*"?|"onCooldown"\s*:\s*")(?:reject|defer)\b` +
		`|\bupdateStrategy\s*:\s*(?:OrderedUpdate|Recreate)\b` +
		`|\bhealthy=(?:yes|no)\b` +
		`|\bdragonfly-traffic=enabled\b` +
		`|\bdr-only\b`,
)

// obsoleteEventReasons are the A-74 renamed/removed Event reasons matched as
// whole tokens. Status-only reasons kept by WE-Q7 (DragonflySyncTimeout) and
// condition types (PITRArchiveReady) are deliberately excluded.
var obsoleteEventReasons = []string{
	"PlannedFailoverCompleted",
	"DragonflyPromotionCompleted",
	"DragonflyUpgradeCompleted",
	"RecoveryComplete",
	"RestoreReclonesComplete",
	"RestoreInPlaceCancelled",
	"PointInTimePartial",
	"PointInTimeCrossSiteUnverified",
	"KeyringRotationRefused",
	"PromotionRefusedPendingReclone",
	"KeyringPhase",
	"PITRArchiveKeySnapshotUnreadable",
	"DragonflyPromotionWaiting",
	"PlannedFailoverHoldAcknowledgementIgnored",
	"PITRSharedArchivePrefix",
}

// mainBranchCRDURLRe matches any raw.githubusercontent.com URL pinned to the
// main branch that points at config/crd or charts/*/crds.
var mainBranchCRDURLRe = regexp.MustCompile(`raw\.githubusercontent\.com/[Ss]hip[Ss]tream/bloodraven/main/(?:config/crd|charts/[^/\s]+/crds)`)

var (
	obsoleteFieldKeyRe  = regexp.MustCompile(`(?:^|[^A-Za-z0-9_-])("?(?:` + strings.Join(obsoleteFieldNames, "|") + `)"?)\s*:`)
	obsoleteFieldPathRe = regexp.MustCompile(`\.(?:` + strings.Join(obsoleteFieldNames, "|") + `)(?:$|[^A-Za-z0-9_-])`)
	obsoleteEventRe     = regexp.MustCompile(`(?:^|[^A-Za-z0-9_])(` + strings.Join(obsoleteEventReasons, "|") + `)(?:$|[^A-Za-z0-9_])`)
)

func isDNSLabelOrDot(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '-' || b == '.'
}

func isWordOrHyphen(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-'
}

// isPrometheusMetricFixturePath returns true for JSON metric sample fixtures
// whose "labels": {"state": "writable"} payloads intentionally use the A-114
// Prometheus label vocabulary rather than CR status enum values.
func isPrometheusMetricFixturePath(relPath string) bool {
	rel := filepath.ToSlash(relPath)
	return strings.HasPrefix(rel, "course/") &&
		strings.Contains(rel, "/tests/fixtures/") &&
		strings.HasSuffix(rel, ".json")
}

// scanV1Alpha1Tokens checks content against all 5 E19 categories. When
// crdURLOnly is true (used for README.md), only category 5 (main-branch CRD
// URLs) is checked.
func scanV1Alpha1Tokens(relPath, content string, crdURLOnly bool) []string {
	var findings []string
	inAllow := false
	openLine := 0
	isMetricFixture := isPrometheusMetricFixturePath(relPath)

	for i, line := range strings.Split(content, "\n") {
		lineNo := i + 1
		if strings.Contains(line, legacyTokensAllowStart) {
			inAllow = true
			openLine = lineNo
			continue
		}
		if strings.Contains(line, legacyTokensAllowEnd) {
			inAllow = false
			continue
		}
		if inAllow {
			continue
		}

		// Category 5: main-branch CRD URLs (always checked, including README.md).
		if m := mainBranchCRDURLRe.FindString(line); m != "" {
			findings = append(findings, fmt.Sprintf("%s:%d: [main-branch-crd-url] %q must be pinned to a release tag", relPath, lineNo, m))
		}
		if crdURLOnly {
			continue
		}

		// Category 1: obsolete field names as YAML/JSON keys or dotted path segments.
		if loc := obsoleteFieldKeyRe.FindStringSubmatchIndex(line); loc != nil {
			tok := line[loc[2]:loc[3]]
			findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-field] key %s:", relPath, lineNo, tok))
		}
		if m := obsoleteFieldPathRe.FindString(line); m != "" {
			findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-field] path segment %q", relPath, lineNo, strings.TrimSpace(m)))
		}
		for _, rx := range obsoleteScopedFieldPaths {
			if m := rx.FindString(line); m != "" {
				findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-field] %q", relPath, lineNo, strings.TrimSpace(m)))
			}
		}

		// Category 2: exact old metadata keys not preceded by DNS-label char or '.'.
		for _, loc := range obsoleteMetadataKeyRe.FindAllStringIndex(line, -1) {
			start, end := loc[0], loc[1]
			if start > 0 && isDNSLabelOrDot(line[start-1]) {
				continue
			}
			findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-metadata-key] %q", relPath, lineNo, line[start:end]))
		}

		// Category 3: obsolete CR enum values in YAML/JSON + obsolete label spellings.
		if !isMetricFixture {
			for _, loc := range obsoleteCREnumRe.FindAllStringIndex(line, -1) {
				start, end := loc[0], loc[1]
				tok := line[start:end]
				// Ensure dr-only is a whole token (not part of a hyphenated word).
				if tok == "dr-only" {
					if (start > 0 && isWordOrHyphen(line[start-1])) || (end < len(line) && isWordOrHyphen(line[end])) {
						continue
					}
				}
				findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-enum] %q", relPath, lineNo, tok))
			}
		}

		// Category 4: obsolete A-74 Event reasons as whole tokens.
		if sub := obsoleteEventRe.FindStringSubmatch(line); len(sub) > 1 {
			findings = append(findings, fmt.Sprintf("%s:%d: [obsolete-event] %q", relPath, lineNo, sub[1]))
		}
	}

	if inAllow {
		findings = append(findings, fmt.Sprintf("%s:%d: unclosed %s block", relPath, openLine, legacyTokensAllowStart))
	}
	return findings
}

// TestNoObsoleteV1Alpha1Tokens enforces the E19 context-aware gate across
// course/, site/content/, site/app/, .agents/, examples/, playground/, and
// README.md.
func TestNoObsoleteV1Alpha1Tokens(t *testing.T) {
	root := repoRoot(t)
	var findings []string

	skipDirs := map[string]bool{
		"node_modules":  true,
		"dist":          true,
		".build":        true,
		".nuxt":         true,
		".output":       true,
		".git":          true,
		"chaos-results": true,
	}

	roots := []string{
		"course",
		"site/content",
		"site/app",
		".agents",
		"examples",
		"playground",
	}
	for _, dir := range roots {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if skipDirs[d.Name()] {
					return filepath.SkipDir
				}
				return nil
			}
			if isBinaryAsset(path) {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			findings = append(findings, scanV1Alpha1Tokens(filepath.ToSlash(rel), string(b), false)...)
			return nil
		})
		if err != nil {
			t.Fatalf("walking %s: %v", dir, err)
		}
	}

	// Category 5 also covers README.md.
	readmePath := filepath.Join(root, "README.md")
	b, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("reading README.md: %v", err)
	}
	findings = append(findings, scanV1Alpha1Tokens("README.md", string(b), true)...)

	if len(findings) > 0 {
		t.Fatalf("found %d obsolete v1alpha1/pre-v1.8.0 token(s):\n%s", len(findings), strings.Join(findings, "\n"))
	}
}

// TestV1Alpha1TokensLintPatterns pins one failing (old) and one passing (new)
// sample for every E19 pattern category, plus PromQL and allow-block rules.
func TestV1Alpha1TokensLintPatterns(t *testing.T) {
	cases := []struct {
		name       string
		path       string
		content    string
		crdURLOnly bool
		wantFail   bool
	}{
		// Category 1: obsolete field names
		{name: "old operatorSecret YAML key fails", path: "examples/mfg.yaml", content: "  operatorSecret: mysql-op\n", wantFail: true},
		{name: "new operatorSecretName YAML key passes", path: "examples/mfg.yaml", content: "  operatorSecretName: mysql-op\n", wantFail: false},
		{name: "old lbIP path fails", path: "site/content/docs/a.md", content: "Set `spec.sites[].lbIP`.\n", wantFail: true},
		{name: "new loadBalancerIP path passes", path: "site/content/docs/a.md", content: "Set `spec.sites[].loadBalancerIP`.\n", wantFail: false},
		{name: "old sidecarImage key fails", path: "examples/mfg.yaml", content: "  sidecarImage: ghcr.io/shipstream/bloodraven-sidecar:1.3.2\n", wantFail: true},
		{name: "new sidecar.image passes", path: "examples/mfg.yaml", content: "  sidecar:\n    image: ghcr.io/shipstream/bloodraven-sidecar:1.10.0\n", wantFail: false},
		{name: "old groupRef key fails", path: "examples/mdb.yaml", content: "  groupRef:\n    name: orders\n", wantFail: true},
		{name: "new failoverGroupRef key passes", path: "examples/mdb.yaml", content: "  failoverGroupRef:\n    name: orders\n", wantFail: false},
		{name: "old stopDatetime key fails", path: "examples/mfg.yaml", content: "  stopDatetime: \"2026-04-15 09:30:00\"\n", wantFail: true},
		{name: "new stopTime key passes", path: "examples/mfg.yaml", content: "  stopTime: \"2026-04-15T09:30:00Z\"\n", wantFail: false},
		{name: "old maxMemoryMb key fails", path: "examples/mfg.yaml", content: "  maxMemoryMb: 512\n", wantFail: true},
		{name: "new maxMemory key passes", path: "examples/mfg.yaml", content: "  maxMemory: 512Mi\n", wantFail: false},
		{name: "old tls.issuerRef path fails", path: "site/content/docs/a.md", content: "Remove `spec.tls.issuerRef`.\n", wantFail: true},
		{name: "cert-manager Certificate issuerRef passes", path: "examples/tls.yaml", content: "kind: Certificate\nspec:\n  issuerRef:\n    name: ca\n", wantFail: false},
		{name: "MysqlBackup spec.retentionPolicy passes", path: "site/content/docs/a.md", content: "Set `spec.retentionPolicy: Keep`.\n", wantFail: false},

		// Category 2: obsolete metadata keys
		{name: "old shipstream.io/role fails", path: "site/content/docs/a.md", content: "Label `shipstream.io/role=primary`.\n", wantFail: true},
		{name: "new bloodraven.shipstream.io/role passes", path: "site/content/docs/a.md", content: "Label `bloodraven.shipstream.io/role=primary`.\n", wantFail: false},
		{name: "API group shipstream.io/v1alpha1 passes", path: "site/content/docs/a.md", content: "apiVersion: shipstream.io/v1alpha1\n", wantFail: false},
		{name: "old hold.verification.shipstream.io fails", path: "site/content/docs/a.md", content: "Annotation `hold.verification.shipstream.io/123`.\n", wantFail: true},
		{name: "new verification-hold.bloodraven.shipstream.io passes", path: "site/content/docs/a.md", content: "Annotation `verification-hold.bloodraven.shipstream.io/123`.\n", wantFail: false},
		{name: "old encryption-adopt annotation fails", path: "site/content/docs/a.md", content: "bloodraven.shipstream.io/encryption-adopt=confirm\n", wantFail: true},
		{name: "new existingData spec passes", path: "site/content/docs/a.md", content: "spec.encryptionAtRest.existingData: LeavePlaintext\n", wantFail: false},

		// Category 3: obsolete CR enums & label values (with PromQL allowed)
		{name: "old YAML role primary-candidate fails", path: "examples/mfg.yaml", content: "    role: primary-candidate\n", wantFail: true},
		{name: "new YAML role PrimaryCandidate passes", path: "examples/mfg.yaml", content: "    role: PrimaryCandidate\n", wantFail: false},
		{name: "PromQL role selector primary-candidate passes", path: "examples/prometheusrule.yaml", content: "expr: bloodraven_site_up{role=\"primary-candidate\"} == 0\n", wantFail: false},
		{name: "PromQL regex role selector passes", path: "examples/prometheusrule.yaml", content: "expr: bloodraven_site_up{role=~\"primary-candidate|read-only\"} == 0\n", wantFail: false},
		{name: "old JSON state writable fails", path: "site/content/docs/a.md", content: "  \"state\": \"writable\"\n", wantFail: true},
		{name: "new JSON state Writable passes", path: "site/content/docs/a.md", content: "  \"state\": \"Writable\"\n", wantFail: false},
		{name: "PromQL state selector writable passes", path: "examples/prometheusrule.yaml", content: "expr: bloodraven_site_state{state=\"writable\"} == 1\n", wantFail: false},
		{name: "old YAML mode timestamp fails", path: "examples/mbv.yaml", content: "    mode: timestamp\n", wantFail: true},
		{name: "new YAML mode Timestamp passes", path: "examples/mbv.yaml", content: "    mode: Timestamp\n", wantFail: false},
		{name: "old scalar updateStrategy fails", path: "examples/mfg.yaml", content: "  updateStrategy: OrderedUpdate\n", wantFail: true},
		{name: "new object updateStrategy passes", path: "examples/mfg.yaml", content: "  updateStrategy:\n    type: OrderedUpdate\n", wantFail: false},
		{name: "old healthy=yes fails", path: "site/content/docs/a.md", content: "bloodraven.shipstream.io/healthy=yes\n", wantFail: true},
		{name: "new healthy=true passes", path: "site/content/docs/a.md", content: "bloodraven.shipstream.io/healthy=true\n", wantFail: false},
		{name: "old dragonfly-traffic=enabled fails", path: "site/content/docs/a.md", content: "bloodraven.shipstream.io/dragonfly-traffic=enabled\n", wantFail: true},
		{name: "new dragonfly-traffic=true passes", path: "site/content/docs/a.md", content: "bloodraven.shipstream.io/dragonfly-traffic=true\n", wantFail: false},
		{name: "old dr-only fails anywhere", path: "site/content/docs/a.md", content: "Use role `dr-only`.\n", wantFail: true},
		{name: "new DisasterRecovery passes", path: "site/content/docs/a.md", content: "Use role `DisasterRecovery`.\n", wantFail: false},

		// Category 4: obsolete A-74 Event reasons
		{name: "old PromotionRefusedPendingReclone fails", path: "site/content/docs/a.md", content: "Event `PromotionRefusedPendingReclone`\n", wantFail: true},
		{name: "new PromotionRefusedReclonePending passes", path: "site/content/docs/a.md", content: "Event `PromotionRefusedReclonePending`\n", wantFail: false},
		{name: "old PlannedFailoverCompleted fails", path: "site/content/docs/a.md", content: "Event `PlannedFailoverCompleted`\n", wantFail: true},
		{name: "new PlannedFailoverSucceeded passes", path: "site/content/docs/a.md", content: "Event `PlannedFailoverSucceeded`\n", wantFail: false},
		{name: "old KeyringPhase fails", path: "site/content/docs/a.md", content: "Event `KeyringPhase`\n", wantFail: true},
		{name: "new KeyringPhaseChanged passes", path: "site/content/docs/a.md", content: "Event `KeyringPhaseChanged`\n", wantFail: false},

		// Category 5: main-branch CRD URLs
		{name: "main config/crd URL fails", path: "README.md", content: "kubectl apply -f https://raw.githubusercontent.com/ShipStream/bloodraven/main/config/crd/bases/shipstream.io_mysqlfailovergroups.yaml\n", crdURLOnly: true, wantFail: true},
		{name: "pinned config/crd URL passes", path: "README.md", content: "kubectl apply -f https://raw.githubusercontent.com/ShipStream/bloodraven/${BLOODRAVEN_VERSION}/config/crd/bases/shipstream.io_mysqlfailovergroups.yaml\n", crdURLOnly: true, wantFail: false},
		{name: "main charts crds URL fails", path: "site/content/docs/a.md", content: "https://raw.githubusercontent.com/ShipStream/bloodraven/main/charts/bloodraven/crds/shipstream.io_mysqlfailovergroups.yaml\n", wantFail: true},
		{name: "pinned charts crds URL passes", path: "site/content/docs/a.md", content: "https://raw.githubusercontent.com/ShipStream/bloodraven/v1.10.0/charts/bloodraven/crds/shipstream.io_mysqlfailovergroups.yaml\n", wantFail: false},

		// Allow block behavior
		{
			name:     "marked allow block passes",
			path:     "site/content/docs/6.operations/10.upgrade-policy.md",
			content:  "<!-- " + legacyTokensAllowStart + " -->\n| `spec.sidecarImage` | `spec.sidecar.image` |\n<!-- " + legacyTokensAllowEnd + " -->\n",
			wantFail: false,
		},
		{
			name:     "unclosed allow block fails",
			path:     "site/content/docs/6.operations/10.upgrade-policy.md",
			content:  "<!-- " + legacyTokensAllowStart + " -->\n| `spec.sidecarImage` | `spec.sidecar.image` |\n",
			wantFail: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := scanV1Alpha1Tokens(tc.path, tc.content, tc.crdURLOnly)
			if tc.wantFail && len(got) == 0 {
				t.Fatalf("expected failure for %q, got none", tc.content)
			}
			if !tc.wantFail && len(got) > 0 {
				t.Fatalf("expected pass for %q, got findings:\n%s", tc.content, strings.Join(got, "\n"))
			}
		})
	}
}
