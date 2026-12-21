package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Issue #373: a plaintext Job's dump.py asks the installed bloodraven
// binary for the schema inventory with the stamp's end step, which it has
// to run anyway, and prints the tool's inventory line right after the
// completion sentinel. Nothing runs after the sentinel (review P1-1), the
// step's other output is logged before it, and any shortfall is an Unknown
// inventory that never fails the backup. A Job built before the inventory
// existed (no BLOODRAVEN_DUMP_INVENTORY) and an encrypted Job's staging run
// (no tool) print none.
func TestDumpScriptReportsSchemaInventory(t *testing.T) {
	sentinel := backupmeta.FormatDumpSchemas(backupmeta.NewDumpSchemas("prod/nightly-1", []string{"b", "a"}, boolPtr(true)))
	for _, tc := range []struct {
		name string
		// toolOut is what the fake tool prints on --end --inventory.
		toolOut string
		// oldJob omits BLOODRAVEN_DUMP_INVENTORY; noTool runs the
		// encrypted staging flow.
		oldJob, noTool bool
		wantLine       string // "" = no inventory line
		wantForwarded  string
	}{
		{name: "the tool's inventory follows the completion sentinel", toolOut: `{"msg":"dump schema inventory"}` + "\n" + sentinel,
			wantLine: sentinel, wantForwarded: `{"msg":"dump schema inventory"}`},
		{name: "a tool that prints no inventory is an Unknown inventory", toolOut: "nothing to see",
			wantLine: "BLOODRAVEN_DUMP_SCHEMAS v=2 location=prod/nightly-1 state=Unknown reason=backup-stamp%20--end%20--inventory%20printed%20no%20inventory", wantForwarded: "nothing to see"},
		{name: "a Job built before the inventory keeps the plain end step", toolOut: sentinel, oldJob: true},
		{name: "encrypted staging leaves the inventory to the uploader", noTool: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			argvLog := filepath.Join(dir, "argv")
			env := map[string]string{
				"BLOODRAVEN_MYSQL_HOST": "lion-pdx:3306", "MYSQL_USER": "backup",
				"BLOODRAVEN_OUTPUT_URL": "prod/nightly-1", "BLOODRAVEN_S3_BUCKET": "bucket",
				"TEST_INVENTORY_OUT": tc.toolOut, "TEST_ARGV_LOG": argvLog,
			}
			if tc.noTool {
				env["BLOODRAVEN_OUTPUT_URL"] = filepath.Join(dir, "staging", "nightly-1")
				delete(env, "BLOODRAVEN_S3_BUCKET")
			} else {
				tool := filepath.Join(dir, "bloodraven")
				// A tool that knows only what its release knew: one built
				// before the inventory refuses the new flags.
				script := "#!/bin/sh\necho \"$*\" >> \"$TEST_ARGV_LOG\"\n" +
					"if [ \"$2\" = --end ] && [ \"$4\" = --inventory ]; then printf '%s\\n' \"$TEST_INVENTORY_OUT\"; fi\nexit 0\n"
				if err := os.WriteFile(tool, []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
				env["BLOODRAVEN_STAMP_TOOL"] = tool
				if !tc.oldJob {
					env["BLOODRAVEN_DUMP_INVENTORY"] = "1"
				}
			}
			out, _ := runEmbeddedBackupPython(t, dumpScript, dumpScriptPrelude, env)
			lines := strings.Split(string(out), "\n")
			if !slices.Contains(lines, "EXIT 0") {
				t.Fatalf("the backup failed:\n%s", out)
			}
			completeAt, inventoryAt := -1, -1
			for i, l := range lines {
				if strings.HasPrefix(l, "BLOODRAVEN_DUMP_COMPLETE ") {
					completeAt = i
				}
				if strings.HasPrefix(l, "BLOODRAVEN_DUMP_SCHEMAS ") {
					if inventoryAt >= 0 {
						t.Fatalf("two inventory lines:\n%s", out)
					}
					inventoryAt = i
				}
			}
			if completeAt < 0 {
				t.Fatalf("no completion sentinel:\n%s", out)
			}
			if !tc.noTool {
				argv, err := os.ReadFile(argvLog)
				if err != nil {
					t.Fatal(err)
				}
				calls := strings.Split(strings.TrimSpace(string(argv)), "\n")
				// The end step is the tool's last call: no step runs
				// after the dump only to collect the inventory.
				last := calls[len(calls)-1]
				want := "backup-stamp --end 2026-11-04T13:00:00.654321Z"
				switch {
				case tc.oldJob && last != want:
					t.Fatalf("an older Job's end step got %q, want exactly %q", last, want)
				case !tc.oldJob && !regexp.MustCompile("^"+regexp.QuoteMeta(want)+` --inventory --dump-began \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$`).MatchString(last):
					t.Fatalf("end step argv %q", last)
				}
				if len(calls) != 2 || calls[0] != "backup-stamp --check" {
					t.Fatalf("tool calls %q, want the check and one end step", calls)
				}
			}
			if tc.wantLine == "" {
				if inventoryAt >= 0 {
					t.Fatalf("unexpected inventory line %q", lines[inventoryAt])
				}
				return
			}
			// Adjacent: the inventory is the line right after the sentinel.
			if inventoryAt != completeAt+1 || lines[inventoryAt] != tc.wantLine {
				t.Fatalf("inventory line %d %q, want %q right after the sentinel at %d:\n%s", inventoryAt, lines[max(inventoryAt, 0)], tc.wantLine, completeAt, out)
			}
			if _, ok := backupmeta.ParseDumpSchemas(lines[inventoryAt]); !ok {
				t.Fatalf("the operator would refuse %q", lines[inventoryAt])
			}
			if tc.wantForwarded != "" {
				at := slices.Index(lines, tc.wantForwarded)
				if at < 0 || at > completeAt {
					t.Fatalf("the end step's other output %q is not before the sentinel (line %d):\n%s", tc.wantForwarded, at, out)
				}
			}
		})
	}
}

// The log reader attaches an inventory line only to the completion sentinel
// before it, and only for the same location; a maximal inventory among
// chatty output stays within the read bounds. The completion sentinel and
// the inventory are independent records (review): output over a bound after
// a sentinel that was read costs only the inventory, and the reader says
// what it found instead of an inventory.
func TestScanJobCompletionLogInventory(t *testing.T) {
	const loc = "prod/ns_ns/nightly-1"
	complete := backupmeta.FormatDumpComplete(backupmeta.DumpComplete{Location: loc, SizeBytes: 7})
	inv := backupmeta.FormatDumpSchemas(backupmeta.NewDumpSchemas(loc, []string{"a", "b"}, boolPtr(false)))
	other := backupmeta.FormatDumpSchemas(backupmeta.NewDumpSchemas("prod/ns_ns/other", []string{"x"}, nil))
	var huge []string
	for i := range 5000 {
		huge = append(huge, fmt.Sprintf("tenant_%057d", i))
	}
	big := backupmeta.FormatDumpSchemas(backupmeta.NewDumpSchemas(loc, huge, boolPtr(true)))
	chatter := strings.Repeat(`{"level":"INFO","msg":"`+strings.Repeat("y", 1500)+`"}`+"\n", 48)
	longLine := strings.Repeat("x", completionLogMaxLine+10)
	flood := strings.Repeat(strings.Repeat("z", 1000)+"\n", completionLogReadLimit/1000+10)
	for _, tc := range []struct {
		name      string
		log       string
		wantFound bool
		want      []string // nil = no inventory
		wantState backupmeta.InventoryState
		wantNote  string
		wantErr   string
	}{
		{name: "after its sentinel", log: complete + "\n" + inv + "\n", wantFound: true, want: []string{"a", "b"}, wantState: backupmeta.InventoryComplete},
		{name: "no trailing newline", log: complete + "\n" + inv, wantFound: true, want: []string{"a", "b"}, wantState: backupmeta.InventoryComplete},
		{name: "before the sentinel is ignored", log: inv + "\n" + complete + "\n", wantFound: true},
		{name: "another location is ignored", log: complete + "\n" + other + "\n", wantFound: true, wantNote: "another location"},
		{name: "a later sentinel drops an earlier inventory", log: complete + "\n" + inv + "\n" + complete + "\n", wantFound: true},
		{name: "no sentinel, no inventory", log: inv + "\n"},
		{name: "a maximal inventory among chatter", log: chatter + complete + "\n" + big + "\n", wantFound: true, wantState: backupmeta.InventoryTruncated},
		{name: "a malformed inventory line keeps the completion", log: complete + "\n" + strings.Replace(inv, "count=2", "count=2147483648", 1) + "\n",
			wantFound: true, wantNote: "malformed"},
		{name: "a long line after the completion keeps it", log: complete + "\n" + longLine + "\n", wantFound: true, wantNote: "over the read bound"},
		{name: "a long line between the pair keeps both", log: complete + "\n" + longLine + "\n" + inv + "\n", wantFound: true, want: []string{"a", "b"}, wantState: backupmeta.InventoryComplete},
		{name: "an unterminated long line after the completion keeps it", log: complete + "\n" + longLine, wantFound: true, wantNote: "over the read"},
		{name: "aggregate overflow after the completion keeps it", log: complete + "\n" + flood, wantFound: true, wantNote: "over the read limit"},
		{name: "aggregate overflow after the pair keeps both", log: complete + "\n" + inv + "\n" + flood, wantFound: true, want: []string{"a", "b"}, wantState: backupmeta.InventoryComplete},
		{name: "an inventory past the read limit is not read", log: complete + "\n" + flood + inv + "\n", wantFound: true, wantNote: "over the read limit"},
		{name: "a long line without a completion is unavailable", log: longLine + "\n", wantErr: "a line exceeded"},
		{name: "aggregate overflow without a completion is unavailable", log: flood + complete + "\n", wantErr: "exceeded read limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scanJobCompletionLog(strings.NewReader(tc.log))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || got.found {
					t.Fatalf("got %+v, %v; want error %q", got, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.found != tc.wantFound {
				t.Fatalf("found = %v", got.found)
			}
			if tc.wantFound && (got.complete.Location != loc || got.complete.SizeBytes != 7) {
				t.Fatalf("completion %+v", got.complete)
			}
			if !strings.Contains(got.schemasNote, tc.wantNote) || tc.wantNote == "" && got.schemasNote != "" {
				t.Fatalf("note %q, want %q", got.schemasNote, tc.wantNote)
			}
			switch {
			case tc.wantState == "" && got.schemas != nil:
				t.Fatalf("unexpected inventory %+v", got.schemas)
			case tc.wantState != "" && (got.schemas == nil || got.schemas.State != tc.wantState):
				t.Fatalf("inventory %+v, want state %s", got.schemas, tc.wantState)
			case tc.want != nil && !slices.Equal(got.schemas.Schemas, tc.want):
				t.Fatalf("schemas %v, want %v", got.schemas.Schemas, tc.want)
			}
			if tc.wantState == backupmeta.InventoryTruncated && (got.schemas.Count != len(huge) || len(got.schemas.Schemas) == 0) {
				t.Fatalf("truncated inventory count %d listed %d", got.schemas.Count, len(got.schemas.Schemas))
			}
		})
	}
}

func TestBackupDumpStatusMerge(t *testing.T) {
	job := &batchv1.Job{}
	job.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: backupStampInitContainerName, Env: []corev1.EnvVar{{
		Name:  "BLOODRAVEN_BACKUP_STAMP",
		Value: `{"kind":"BloodravenBackupStamp","version":1,"dumpFilters":{"includeSchemas":["a","b"],"excludeSchemas":[]}}`,
	}}}}
	job.Spec.Template.Spec.Containers = []corev1.Container{{Name: backupJobContainerName, Env: []corev1.EnvVar{{
		Name: "BLOODRAVEN_DUMP_OPTIONS", Value: `{"includeSchemas":["a","b"],"threads":4}`,
	}}}}
	certified := metav1.Condition{Status: metav1.ConditionTrue}
	unavailable := metav1.Condition{Status: metav1.ConditionFalse, Message: "completion logs unavailable"}
	complete := backupmeta.NewDumpSchemas("loc", []string{"b", "a"}, boolPtr(true))
	unknown := backupmeta.UnknownDumpSchemas("loc", "read @.json: boom")

	got := backupDumpStatus(nil, job, &complete, "", certified)
	if got.Filters == nil || !slices.Equal(got.Filters.IncludeSchemas, []string{"a", "b"}) || len(got.Filters.ExcludeSchemas) != 0 {
		t.Fatalf("filters %+v", got.Filters)
	}
	if got.Inventory != v1beta1.BackupSchemaInventoryComplete || !slices.Equal(got.Schemas, []string{"a", "b"}) ||
		got.SchemaCount == nil || *got.SchemaCount != 2 || got.Consistent == nil || !*got.Consistent || got.InventoryMessage != "" {
		t.Fatalf("complete inventory %+v", got)
	}
	if c, known := got.ContainsSchema("a"); !c || !known {
		t.Fatal("a is in the dump")
	}
	if c, known := got.ContainsSchema("z"); c || !known {
		t.Fatal("a complete inventory proves z is absent")
	}

	// A known inventory is never replaced by a later collection that
	// could not read one.
	if again := backupDumpStatus(got, job, nil, "", unavailable); again.Inventory != v1beta1.BackupSchemaInventoryComplete || len(again.Schemas) != 2 {
		t.Fatalf("a known inventory was downgraded: %+v", again)
	}

	pending := backupDumpStatus(nil, nil, nil, "", unavailable)
	if pending.Inventory != v1beta1.BackupSchemaInventoryUnknown || pending.Filters != nil || pending.SchemaCount != nil ||
		!strings.Contains(pending.InventoryMessage, "completion logs unavailable") {
		t.Fatalf("unavailable logs: %+v", pending)
	}
	if _, known := pending.ContainsSchema("a"); known {
		t.Fatal("an unknown inventory knows nothing")
	}
	// A retried collection upgrades an Unknown inventory.
	if up := backupDumpStatus(pending, job, &complete, "", certified); up.Inventory != v1beta1.BackupSchemaInventoryComplete || up.Filters == nil {
		t.Fatalf("not upgraded: %+v", up)
	}
	if u := backupDumpStatus(nil, job, &unknown, "", certified); u.Inventory != v1beta1.BackupSchemaInventoryUnknown || !strings.Contains(u.InventoryMessage, "boom") {
		t.Fatalf("job-reported unknown: %+v", u)
	}
	// No line parsed: the message reports that fact, and does not claim
	// that an older producer ran (a lost line looks the same).
	if old := backupDumpStatus(nil, job, nil, "", certified); old.Inventory != v1beta1.BackupSchemaInventoryUnknown ||
		!strings.Contains(old.InventoryMessage, "holds no schema inventory line") || strings.Contains(old.InventoryMessage, "release") {
		t.Fatalf("no inventory line: %+v", old)
	}
	if noted := backupDumpStatus(nil, job, nil, "the log after the completion sentinel was over the read limit", certified); noted.Inventory != v1beta1.BackupSchemaInventoryUnknown ||
		!strings.Contains(noted.InventoryMessage, "over the read limit") {
		t.Fatalf("noted: %+v", noted)
	}
	// A count the status field cannot hold never reaches it (the parser
	// refuses such a line; this is the merge's own guard).
	oversized := complete
	oversized.State, oversized.Count = backupmeta.InventoryTruncated, math.MaxInt32+1
	if big := backupDumpStatus(nil, job, &oversized, "", certified); big.Inventory != v1beta1.BackupSchemaInventoryUnknown || big.SchemaCount != nil || len(big.Schemas) != 0 {
		t.Fatalf("oversized count: %+v", big)
	}
	withGtid := complete
	withGtid.GtidExecutedInconsistent = boolPtr(true)
	if g := backupDumpStatus(nil, job, &withGtid, "", certified); g.GtidExecutedInconsistent == nil || !*g.GtidExecutedInconsistent || g.Consistent == nil || !*g.Consistent {
		t.Fatalf("gtid observation: %+v", g)
	}

	var truncated v1beta1.BackupDumpStatus
	truncated.Inventory, truncated.Schemas = v1beta1.BackupSchemaInventoryTruncated, []string{"a"}
	if c, known := truncated.ContainsSchema("a"); !c || !known {
		t.Fatal("a listed schema is in a truncated dump")
	}
	if _, known := truncated.ContainsSchema("z"); known {
		t.Fatal("a truncated inventory cannot prove absence")
	}
}

// The stamp template the real Job builder pins is where status.dump.filters
// comes from.
func TestBackupJobDumpFiltersFromBuiltJob(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	fg := fgWithBackup()
	fg.Spec.Backup.Profiles[0].Dump = &v1beta1.DumpOptions{IncludeSchemas: []string{"tenant_a"}, ExcludeSchemas: []string{"scratch"}}
	fg.Status.ActiveSite = "iad"
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: "iad", State: v1beta1.SiteStateWritable}}
	mb := backupCR("filters", fg.Name, "nightly-s3")
	r, c := newBackupReconciler(t, fg, mb, operatorCredsSecret())
	reconcileUntilStable(t, r, mb.Name)
	var job batchv1.Job
	if err := c.Get(context.Background(), client.ObjectKey{Name: backupJobName(mb.Name), Namespace: mb.Namespace}, &job); err != nil {
		t.Fatal(err)
	}
	f := backupJobDumpFilters(&job)
	if f == nil || !slices.Equal(f.IncludeSchemas, []string{"tenant_a"}) || !slices.Equal(f.ExcludeSchemas, []string{"scratch"}) {
		t.Fatalf("filters %+v", f)
	}
}

// Review P2: status.dump.filters is what the Job's containers received, not
// the raw env text. The kubelet expands EnvVar.Value ("$$" to "$",
// "$(NAME)" to an earlier variable), so a Job built before the templates
// were escaped ran with other filters than its raw template spells; a value
// that depends on environment the operator cannot see, or a stamp that
// disagrees with the options handed to mysqlsh, is unknown.
func TestBackupJobDumpFiltersFollowEnvExpansion(t *testing.T) {
	stamp := func(include string) string {
		return `{"kind":"BloodravenBackupStamp","version":1,"dumpFilters":{"includeSchemas":[` + include + `],"excludeSchemas":[]}}`
	}
	job := func(stampEnv, optsEnv []corev1.EnvVar) *batchv1.Job {
		j := &batchv1.Job{}
		j.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: backupStampInitContainerName, Env: stampEnv}}
		j.Spec.Template.Spec.Containers = []corev1.Container{{Name: backupJobContainerName, Env: optsEnv}}
		return j
	}
	env := func(name, value string) corev1.EnvVar { return corev1.EnvVar{Name: name, Value: value} }
	for _, tc := range []struct {
		name string
		job  *batchv1.Job
		want []string // nil = unknown
	}{
		{name: "an escaped literal dollar", want: []string{"tenant$$blue"},
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant$$$$blue"`))},
				[]corev1.EnvVar{env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant$$$$blue"]}`)})},
		{name: "an older Job's unescaped double dollar reached mysqlsh as one", want: []string{"tenant$blue"},
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant$$blue"`))},
				[]corev1.EnvVar{env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant$$blue"]}`)})},
		{name: "a reference both containers resolve alike", want: []string{"tenant_prod"},
			job: job([]corev1.EnvVar{env("STAGE", "prod"), env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant_$(STAGE)"`))},
				[]corev1.EnvVar{env("STAGE", "prod"), env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant_$(STAGE)"]}`)})},
		{name: "a reference to a preceding variable only one container has",
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant_$(HOME)"`))},
				[]corev1.EnvVar{env("HOME", "/mysqlsh"), env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant_$(HOME)"]}`)})},
		{name: "a reference the containers resolve differently",
			job: job([]corev1.EnvVar{env("STAGE", "a"), env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant_$(STAGE)"`))},
				[]corev1.EnvVar{env("STAGE", "b"), env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant_$(STAGE)"]}`)})},
		{name: "a reference to a runtime value",
			job: job([]corev1.EnvVar{{Name: "STAGE", ValueFrom: &corev1.EnvVarSource{}}, env("BLOODRAVEN_BACKUP_STAMP", stamp(`"tenant_$(STAGE)"`))},
				[]corev1.EnvVar{env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["tenant_x"]}`)})},
		{name: "the stamp and the dump options disagree",
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"a"`))},
				[]corev1.EnvVar{env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["b"]}`)})},
		{name: "no dump options to compare with",
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"a"`))}, nil)},
		{name: "no stamp",
			job: job(nil, []corev1.EnvVar{env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["a"]}`)})},
		{name: "two copies of the stamp that differ",
			job: job([]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"a"`))},
				[]corev1.EnvVar{env("BLOODRAVEN_BACKUP_STAMP", stamp(`"b"`)), env("BLOODRAVEN_DUMP_OPTIONS", `{"includeSchemas":["a"]}`)})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := backupJobDumpFilters(tc.job)
			switch {
			case tc.want == nil && got != nil:
				t.Fatalf("filters %+v, want unknown", got)
			case tc.want != nil && (got == nil || !slices.Equal(got.IncludeSchemas, tc.want) || len(got.ExcludeSchemas) != 0):
				t.Fatalf("filters %+v, want include %v", got, tc.want)
			}
		})
	}
}

// A schema filter with dollars reaches the stamp, mysqlsh and status as the
// profile wrote it: the Job builder escapes both JSON env values, and both
// the kubelet's expansion and the status reader undo exactly that.
func TestBackupJobEscapesDollarFilters(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "plaintext", true: "encrypted"}[encrypted], func(t *testing.T) {
			include, exclude := []string{"tenant$$blue", "$(HOME)", "plain"}, []string{"scratch$"}
			fg := fgWithBackup()
			fg.Spec.Backup.Profiles[0].Dump = &v1beta1.DumpOptions{IncludeSchemas: include, ExcludeSchemas: exclude}
			mb := backupCR("dollars", fg.Name, "nightly-s3")
			mb.UID = "backup-uid"
			in := BackupJobInputs{FailoverGroup: fg, Backup: mb, Profile: fg.Spec.Backup.Profiles[0],
				SourceSite: fg.Spec.Sites[0].Name, CredsSecretName: "creds", ScriptsConfigMapName: "scripts"}
			if encrypted {
				in.Profile.Encryption = &v1beta1.BackupEncryptionSpec{Algorithm: "AES-256-GCM",
					PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "pass", Key: "passphrase"}}
				in.DumpKeySecretName = "dump-key"
			}
			job, err := BuildBackupJob(in)
			if err != nil {
				t.Fatal(err)
			}
			spec := job.Spec.Template.Spec
			seen := map[string]int{}
			for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
				for _, e := range c.Env {
					if e.Name != "BLOODRAVEN_BACKUP_STAMP" && e.Name != "BLOODRAVEN_DUMP_OPTIONS" {
						continue
					}
					seen[e.Name]++
					// What the container receives, by the kubelet's rule.
					received := expandBackupEnvironment(e.Value, map[string]backupEnvironmentValue{"HOME": {value: "/mysqlsh", known: true}})
					var f backupmeta.DumpFilters
					if !received.known || json.Unmarshal([]byte(received.value), &f) != nil {
						t.Fatalf("%s/%s does not reach the container as JSON: %+v", c.Name, e.Name, received)
					}
					if e.Name == "BLOODRAVEN_BACKUP_STAMP" {
						var s backupmeta.Stamp
						if err := json.Unmarshal([]byte(received.value), &s); err != nil {
							t.Fatal(err)
						}
						f = s.DumpFilters
					}
					if !slices.Equal(f.IncludeSchemas, include) || !slices.Equal(f.ExcludeSchemas, exclude) {
						t.Fatalf("%s/%s receives filters %+v", c.Name, e.Name, f)
					}
				}
			}
			if seen["BLOODRAVEN_BACKUP_STAMP"] == 0 || seen["BLOODRAVEN_DUMP_OPTIONS"] != 1 {
				t.Fatalf("env carriers %v", seen)
			}
			got := backupJobDumpFilters(job)
			if got == nil || !slices.Equal(got.IncludeSchemas, include) || !slices.Equal(got.ExcludeSchemas, exclude) {
				t.Fatalf("status filters %+v", got)
			}
		})
	}
}

// End to end through Reconcile: a succeeded backup whose producing Job
// reported an inventory records it in status.dump.
func TestMysqlBackupReconciler_RecordsDumpInventory(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	r, c, _, mb, _ := backupMetadataFixture(t, false)
	location := "prod_backups/db dumps/ns_ns/metadata"
	backupMetadataLogs(t, r, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, backupmeta.FormatDumpComplete(backupmeta.DumpComplete{Location: location, SizeBytes: 1}))
		_, _ = fmt.Fprintln(w, backupmeta.FormatDumpSchemas(backupmeta.NewDumpSchemas(location, []string{"tenant b", "tenant_a", "備份"}, boolPtr(true))))
	})
	r.Recorder = record.NewFakeRecorder(20)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(mb)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(mb), mb); err != nil {
		t.Fatal(err)
	}
	d := mb.Status.Dump
	if mb.Status.Phase != v1beta1.BackupPhaseSucceeded || d == nil || d.Inventory != v1beta1.BackupSchemaInventoryComplete ||
		!slices.Equal(d.Schemas, []string{"tenant b", "tenant_a", "備份"}) || d.SchemaCount == nil || *d.SchemaCount != 3 ||
		d.Consistent == nil || !*d.Consistent || d.Filters == nil || len(d.Filters.IncludeSchemas)+len(d.Filters.ExcludeSchemas) != 0 {
		t.Fatalf("status.dump = %+v (phase %s)", d, mb.Status.Phase)
	}
}
