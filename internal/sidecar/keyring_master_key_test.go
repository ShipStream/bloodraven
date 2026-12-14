package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// Issue #175: the primary's InnoDB master key bootstrap, the
// InnoDBMasterKey status the operator's seal gate reads, and the system
// tablespace fix-up on a sealed keyring without a usable key.

const (
	testServerUUID   = "8a1c5a10-0000-11f1-8000-0a0000000001"
	testPreviousUUID = "8a1c5a10-0000-11f1-8000-0a00000000ff"
)

// keyringDocument renders a component_keyring_file document in the shape
// mysql:9.7 writes (internal/mysql/testdata/keyring-mysql97-*.json) with
// one element per data_id.
func keyringDocument(dataIDs ...string) []byte {
	type element struct {
		User      string `json:"user"`
		DataID    string `json:"data_id"`
		DataType  string `json:"data_type"`
		Data      string `json:"data"`
		Extension []any  `json:"extension"`
	}
	doc := struct {
		Version  string    `json:"version"`
		Elements []element `json:"elements"`
	}{Version: "1.0", Elements: []element{}}
	for _, id := range dataIDs {
		doc.Elements = append(doc.Elements, element{DataID: id, DataType: "AES", Data: "00", Extension: []any{}})
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return raw
}

// addKeyringElement appends a key to the keyring document at path, as
// MySQL does when it stores a key. Content that is not a keyring document
// is left alone.
func addKeyringElement(path, dataID string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return
	}
	elements, ok := doc["elements"].([]any)
	if !ok {
		return
	}
	doc["elements"] = append(elements, map[string]any{
		"user": "", "data_id": dataID, "data_type": "AES", "data": "00", "extension": []any{},
	})
	out, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		panic(err)
	}
}

func binlogKeys(uuid string) []string {
	return []string{"MySQLReplicationKey_" + uuid, "MySQLReplicationKey_" + uuid + "_1"}
}

func innodbKey(uuid string) string {
	return internalmysql.InnoDBMasterKeyPrefix + uuid + "-1"
}

// noAnchorCoverage is the coverage with redoLog and undoLog off and the
// system tablespace as given: no durable encryption anchor unless sys.
func noAnchorCoverage(sys bool) *KeyringCoverage {
	return &KeyringCoverage{SystemTablespaceEncrypted: new(sys), RedoLogEncrypted: new(false), UndoLogEncrypted: new(false)}
}

// primaryFixture is an agent on the operator-named primary: writable
// MySQL, writable (unsealed) keyring, escrow armed, and the coverage with
// which a site starts without an InnoDB master key (redoLog and undoLog
// off, nothing encrypted yet).
func primaryFixture(t *testing.T, doc []byte) *agentFixture {
	t.Helper()
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = false
	f.mysql.coverage = noAnchorCoverage(false)
	if err := os.WriteFile(f.keyring, doc, 0o600); err != nil {
		t.Fatalf("write keyring: %v", err)
	}
	return f
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) count(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), substr)
}

func captureAgentLogs(f *agentFixture) *syncBuffer {
	buf := &syncBuffer{}
	f.agent.logger = slog.New(slog.NewTextHandler(buf, nil))
	return buf
}

// --- bootstrap trigger ----------------------------------------------

// The reproduced failure: with redoLog and undoLog coverage off the
// keyring holds only binary log keys. The document is not empty, so the
// old trigger never fired and the site sealed without an InnoDB master
// key.
func TestKeyringAgent_BootstrapsMasterKeyWhenKeyringHoldsOnlyBinlogKeys(t *testing.T) {
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	f.agent.tick(context.Background())

	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d, want 1: a binlog-key-only keyring has no InnoDB master key", got)
	}
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Fatalf("InnoDBMasterKey = %v after the bootstrap, want true", st.InnoDBMasterKey)
	}
	if st.LastError != "" {
		t.Errorf("LastError = %q", st.LastError)
	}
	// The same tick escrows the bytes that hold the new key.
	received, _ := f.escrow.snapshot()
	if len(received) != 1 || !bytes.Contains(received[0], []byte(innodbKey(testServerUUID))) {
		t.Fatalf("escrowed %d documents, want one holding %s", len(received), innodbKey(testServerUUID))
	}
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Errorf("rotate calls = %d after the key exists, want 1", got)
	}
}

func TestKeyringAgent_BootstrapsMasterKeyOnEmptyDocument(t *testing.T) {
	f := primaryFixture(t, []byte("{\"version\":\"1.0\",\"elements\":[]}\n"))
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d, want 1 on an empty document", got)
	}
}

// A clone recipient's keyring can hold the InnoDB key of its previous
// server_uuid. With nothing encrypted InnoDB does not use that key, so
// the recipient still needs one of its own.
func TestKeyringAgent_BootstrapsMasterKeyWhenOnlyAPreviousIdentityHasOne(t *testing.T) {
	f := primaryFixture(t, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testPreviousUUID))...))
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d, want 1: a previous identity's key is not usable", got)
	}
}

func TestKeyringAgent_NoBootstrapWhenMasterKeyUsable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		doc      []byte
		coverage *KeyringCoverage
	}{
		{
			name:     "own key",
			doc:      keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...),
			coverage: noAnchorCoverage(false),
		},
		{
			// A clone recipient of a donor whose mysql tablespace is
			// encrypted keeps using the donor's key.
			name:     "donor key in use",
			doc:      keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testPreviousUUID))...),
			coverage: noAnchorCoverage(true),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := primaryFixture(t, tc.doc)
			f.mysql.coverage = tc.coverage
			f.agent.tick(context.Background())
			if got := f.mysql.rotateCalls.Load(); got != 0 {
				t.Fatalf("rotate calls = %d, want 0 with a usable key", got)
			}
			if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
				t.Errorf("InnoDBMasterKey = %v, want true", st.InnoDBMasterKey)
			}
		})
	}
}

// Only the writable, operator-named primary with a writable keyring
// bootstraps. A follower's key is created by the operator, unlogged,
// under its follower-mutation gate.
func TestKeyringAgent_NoBootstrapOffThePrimary(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*agentFixture)
	}{
		{"read-only replica", func(f *agentFixture) { f.mysql.readOnly = true }},
		{"another site is active", func(f *agentFixture) { f.agent.topology.Set("pdx", time.Now()) }},
		{"topology unknown", func(f *agentFixture) { f.agent.topology = nil }},
		{"sealed keyring", func(f *agentFixture) { f.mysql.component.ReadOnly = true }},
		{"component not active", func(f *agentFixture) { f.mysql.component.Status = "Disabled" }},
		{"escrow disarmed", func(f *agentFixture) { f.agent.cfg.EscrowArmed = false }},
		{"read_only unknown", func(f *agentFixture) { f.mysql.readOnlyErr = errors.New("gone") }},
		{"identity unknown", func(f *agentFixture) { f.mysql.uuidErr = errors.New("gone") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
			tc.mutate(f)
			f.agent.tick(context.Background())
			if got := f.mysql.rotateCalls.Load(); got != 0 {
				t.Fatalf("rotate calls = %d, want 0", got)
			}
		})
	}
}

// The post-condition: a rotation that leaves the server without a usable
// key is not repeated. Every rotation rewraps the primary's tablespace
// keys, so a loop would rewrap them every 5 seconds forever.
func TestKeyringAgent_BootstrapThatGivesNoUsableKeyIsNotRepeated(t *testing.T) {
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	f.agent.cfg.EncryptSystemTablespace = true
	f.mysql.rotateStoresNoKey = true
	logs := captureAgentLogs(f)

	for range 4 {
		f.agent.tick(context.Background())
	}
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d over 4 ticks, want 1", got)
	}
	if st := f.agent.Snapshot(); !strings.Contains(st.LastError, errBootstrapNoUsableKey.Error()) {
		t.Errorf("LastError = %q, want %q", st.LastError, errBootstrapNoUsableKey)
	}
	if got := logs.count("still has no usable master key"); got != 1 {
		t.Errorf("logged the unusable bootstrap %d times, want once", got)
	}
	if got := f.mysql.encryptCalls.Load(); got != 0 {
		t.Errorf("encrypt calls = %d: the system tablespace waits for the key", got)
	}
}

// A failing bootstrap is retried at most once per
// masterKeyBootstrapRetryInterval, and its error stays reported in
// between.
func TestKeyringAgent_FailedBootstrapBacksOff(t *testing.T) {
	f := primaryFixture(t, []byte(`{"version":"1.0","elements":[]}`))
	f.mysql.rotateErr = errors.New("ERROR 1290")
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	f.agent.now = func() time.Time { return now }

	f.agent.tick(context.Background())
	f.agent.tick(context.Background())
	now = now.Add(masterKeyBootstrapRetryInterval - time.Second)
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d within the retry interval, want 1", got)
	}
	if st := f.agent.Snapshot(); !strings.Contains(st.LastError, "bootstrap innodb master key: ERROR 1290") {
		t.Errorf("LastError = %q while backing off", st.LastError)
	}

	now = now.Add(time.Second)
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 2 {
		t.Fatalf("rotate calls = %d after the retry interval, want 2", got)
	}

	// The retry succeeds: the error clears and nothing rotates again.
	f.mysql.rotateErr = nil
	now = now.Add(masterKeyBootstrapRetryInterval)
	f.agent.tick(context.Background())
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 3 {
		t.Fatalf("rotate calls = %d, want 3", got)
	}
	if st := f.agent.Snapshot(); st.LastError != "" || st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Errorf("after the successful retry: LastError=%q InnoDBMasterKey=%v", st.LastError, st.InnoDBMasterKey)
	}
}

// The bootstrap is not an admin rotation: it does not set RotateDone and
// leaves the admin rotation (cfg.Rotate) to run on its own.
func TestKeyringAgent_BootstrapIsNotAnAdminRotation(t *testing.T) {
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	f.agent.tick(context.Background())
	if st := f.agent.Snapshot(); st.RotateDone || st.RotateRequested {
		t.Errorf("bootstrap reported as admin rotation: %+v", st)
	}
}

// --- status ---------------------------------------------------------

// InnoDBMasterKey is computed from the bytes Digest is computed from,
// including in Snapshot, which reads the file again.
func TestKeyringStatus_InnoDBMasterKeyFollowsTheDigestBytes(t *testing.T) {
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true // a replica: nothing writes the file but the test
	binlogOnly := keyringDocument(binlogKeys(testServerUUID)...)
	if err := os.WriteFile(f.keyring, binlogOnly, 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey == nil || *st.InnoDBMasterKey || st.Digest != digestOf(binlogOnly) {
		t.Fatalf("binlog-only document: InnoDBMasterKey=%v digest=%s", st.InnoDBMasterKey, st.Digest)
	}
	if st.ServerUUID != testServerUUID {
		t.Errorf("ServerUUID = %q", st.ServerUUID)
	}

	withKey := keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...)
	if err := os.WriteFile(f.keyring, withKey, 0o600); err != nil {
		t.Fatal(err)
	}
	// Bytes read after the sample are not judged with its identity (they
	// may come from a restarted server): unknown until the next tick
	// samples them (S2).
	st = f.agent.Snapshot()
	if st.InnoDBMasterKey != nil || st.Digest != digestOf(withKey) {
		t.Fatalf("after MySQL stored a key, before a tick: InnoDBMasterKey=%s digest=%s, want unknown", fmtVerdict(st.InnoDBMasterKey), st.Digest)
	}
	f.agent.tick(context.Background())
	st = f.agent.Snapshot()
	if st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey || st.Digest != digestOf(withKey) {
		t.Fatalf("after MySQL stored a key and a tick: InnoDBMasterKey=%s digest=%s", fmtVerdict(st.InnoDBMasterKey), st.Digest)
	}

	if err := os.WriteFile(f.keyring, []byte("not a keyring document"), 0o600); err != nil {
		t.Fatal(err)
	}
	if st = f.agent.Snapshot(); st.InnoDBMasterKey != nil {
		t.Errorf("unparseable file: InnoDBMasterKey = %v, want unknown", *st.InnoDBMasterKey)
	}
	if err := os.Remove(f.keyring); err != nil {
		t.Fatal(err)
	}
	if st = f.agent.Snapshot(); st.InnoDBMasterKey != nil {
		t.Errorf("missing file: InnoDBMasterKey = %v, want unknown", *st.InnoDBMasterKey)
	}
}

// Unknown until MySQL answers, and unknown again when it stops answering:
// a restarted server may carry another server_uuid.
func TestKeyringStatus_InnoDBMasterKeyUnknownWithoutEvidence(t *testing.T) {
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true
	if err := os.WriteFile(f.keyring, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := f.agent.Snapshot(); st.InnoDBMasterKey != nil {
		t.Fatalf("before MySQL answered: InnoDBMasterKey = %v, want unknown", *st.InnoDBMasterKey)
	}
	f.agent.tick(context.Background())
	if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Fatalf("after MySQL answered: InnoDBMasterKey = %v, want true", st.InnoDBMasterKey)
	}
	f.mysql.uuidErr = errors.New("connection refused")
	f.agent.tick(context.Background())
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey != nil {
		t.Fatalf("after MySQL stopped answering: InnoDBMasterKey = %v, want unknown", *st.InnoDBMasterKey)
	}
	// The identity is forgotten with the verdict: a restart may have
	// changed it (a clone does), and the operator must not pair the old
	// one with the new file.
	if st.ServerUUID != "" {
		t.Errorf("ServerUUID = %q after the identity read failed, want none", st.ServerUUID)
	}
	if !st.InnoDBMasterKeyReported {
		t.Error("InnoDBMasterKeyReported = false: the operator would take unknown for an old sidecar")
	}
	if !strings.Contains(st.LastError, "innodb master key evidence") {
		t.Errorf("LastError = %q", st.LastError)
	}
}

// The two fields keep the operator's wire names.
func TestKeyringStatus_MasterKeyFieldsDecodeOnTheOperatorSide(t *testing.T) {
	usable := false
	raw, err := json.Marshal(KeyringStatus{Enabled: true, ServerUUID: testServerUUID, InnoDBMasterKey: &usable, InnoDBMasterKeyReported: true})
	if err != nil {
		t.Fatal(err)
	}
	var got internalmysql.KeyringStatus
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.ServerUUID != testServerUUID || got.InnoDBMasterKey == nil || *got.InnoDBMasterKey || !got.InnoDBMasterKeyReported {
		t.Fatalf("decoded %s as %+v", raw, got)
	}
	// Unknown from an agent: the verdict is absent and the report flag
	// still says so.
	f := newAgentFixture(t, nil)
	raw, err = json.Marshal(f.agent.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(`"innodbMasterKey":`)) || bytes.Contains(raw, []byte(`"serverUUID"`)) ||
		!bytes.Contains(raw, []byte(`"innodbMasterKeyReported":true`)) {
		t.Errorf("an agent that knows nothing yet sent %s", raw)
	}
}

// --- system tablespace ----------------------------------------------

// On a sealed keyring without a usable master key ALTER TABLESPACE mysql
// ENCRYPTION='Y' can only fail with 1533: it is skipped, reported, and
// logged once.
func TestKeyringAgent_SkipsSystemTablespaceOnSealedKeylessKeyring(t *testing.T) {
	f := newAgentFixture(t, func(c *KeyringConfig) {
		c.EscrowArmed = false
		c.EncryptSystemTablespace = true
	})
	f.mysql.component.ReadOnly = true
	f.mysql.coverage = noAnchorCoverage(false)
	f.mysql.readOnly = false
	if err := os.WriteFile(f.keyring, keyringDocument(binlogKeys(testServerUUID)...), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := captureAgentLogs(f)
	f.agent.tick(context.Background())
	f.agent.tick(context.Background())

	if got := f.mysql.encryptCalls.Load(); got != 0 {
		t.Fatalf("encrypt calls = %d, want 0 on a sealed keyring without a usable key", got)
	}
	if got := f.mysql.rotateCalls.Load(); got != 0 {
		t.Fatalf("rotate calls = %d on a sealed keyring", got)
	}
	if st := f.agent.Snapshot(); !strings.Contains(st.LastError, errSystemTablespaceNoUsableKey.Error()) {
		t.Errorf("LastError = %q", st.LastError)
	}
	if got := logs.count("not encrypting the mysql system tablespace"); got != 1 {
		t.Errorf("logged the skip %d times, want once", got)
	}
}

// With a usable key the statement works against a sealed keyring and
// still runs there.
func TestKeyringAgent_EncryptsSystemTablespaceOnSealedKeyringWithUsableKey(t *testing.T) {
	f := newAgentFixture(t, func(c *KeyringConfig) {
		c.EscrowArmed = false
		c.EncryptSystemTablespace = true
	})
	f.mysql.component.ReadOnly = true
	f.mysql.coverage = noAnchorCoverage(false)
	f.mysql.readOnly = false
	if err := os.WriteFile(f.keyring, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...), 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	if got := f.mysql.encryptCalls.Load(); got != 1 {
		t.Fatalf("encrypt calls = %d, want 1", got)
	}
}

// --- the verdict's inputs (F2, F8) ----------------------------------

// The verdict adds two cheap reads per tick (identity and anchors, around
// the keyring file read; no tablespace count) to the reads the tick makes
// anyway.
func TestKeyringAgent_MasterKeyVerdictAddsOnlyTheIdentityRead(t *testing.T) {
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true
	if err := os.WriteFile(f.keyring, keyringDocument(binlogKeys(testServerUUID)...), 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	if c, cov, id := f.mysql.componentCalls.Load(), f.mysql.coverageCalls.Load(), f.mysql.uuidCalls.Load(); c != 1 || cov != 1 || id != 2 {
		t.Fatalf("per tick: %d component, %d coverage, %d identity reads; want 1, 1 and 2", c, cov, id)
	}
}

// The anchor comes from the identity read (the fake takes its flags from
// the coverage fixture): the mysql tablespace, the redo log or the undo
// log encrypted. A key of the
// server's own identity is usable whatever the anchors; without one, an
// unknown anchor leaves the verdict unknown.
func TestKeyringAgent_MasterKeyVerdictFromCoverage(t *testing.T) {
	own := keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...)
	donor := keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testPreviousUUID))...)
	binlogOnly := keyringDocument(binlogKeys(testServerUUID)...)
	yes, no := new(true), new(false)
	for _, tc := range []struct {
		name     string
		doc      []byte
		coverage *KeyringCoverage
		want     *bool
	}{
		{"donor key, mysql tablespace encrypted", donor, noAnchorCoverage(true), yes},
		{"donor key, redo log encrypted", donor, &KeyringCoverage{RedoLogEncrypted: new(true)}, yes},
		{"donor key, undo log encrypted", donor, &KeyringCoverage{UndoLogEncrypted: new(true)}, yes},
		{"donor key, no anchor", donor, noAnchorCoverage(false), no},
		{"donor key, no mysql tablespace row", donor, &KeyringCoverage{RedoLogEncrypted: new(false), UndoLogEncrypted: new(false)}, no},
		{"donor key, redo unknown", donor, &KeyringCoverage{UndoLogEncrypted: new(false)}, nil},
		{"own key, anchors unknown", own, &KeyringCoverage{}, yes},
		{"binlog keys only, anchors unknown", binlogOnly, &KeyringCoverage{}, no},
		{"binlog keys only, mysql tablespace encrypted", binlogOnly, noAnchorCoverage(true), no},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAgentFixture(t, nil)
			f.mysql.readOnly = true
			f.mysql.coverage = tc.coverage
			if err := os.WriteFile(f.keyring, tc.doc, 0o600); err != nil {
				t.Fatal(err)
			}
			f.agent.tick(context.Background())
			got := f.agent.Snapshot().InnoDBMasterKey
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("InnoDBMasterKey = %v, want %v", fmtVerdict(got), fmtVerdict(tc.want))
			}
		})
	}
}

func fmtVerdict(v *bool) string {
	if v == nil {
		return "unknown"
	}
	if *v {
		return "true"
	}
	return "false"
}

// Snapshot pairs the file it reads now with the last tick's evidence;
// evidence older than three poll intervals is not used (a restart since
// may have changed server_uuid).
func TestKeyringStatus_StaleEvidenceIsUnknown(t *testing.T) {
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	f.agent.now = func() time.Time { return now }
	if err := os.WriteFile(f.keyring, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...), 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	now = now.Add(masterKeyEvidenceMaxAge * f.agent.cfg.PollInterval)
	if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Fatalf("evidence %d polls old: InnoDBMasterKey = %s, want true", masterKeyEvidenceMaxAge, fmtVerdict(st.InnoDBMasterKey))
	}
	now = now.Add(time.Second)
	if st := f.agent.Snapshot(); st.InnoDBMasterKey != nil {
		t.Fatalf("evidence older than %d polls: InnoDBMasterKey = %v, want unknown", masterKeyEvidenceMaxAge, *st.InnoDBMasterKey)
	}
	f.agent.tick(context.Background())
	if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Fatalf("after a fresh tick: InnoDBMasterKey = %s, want true", fmtVerdict(st.InnoDBMasterKey))
	}
}

// --- the bootstrap latch (F11) ---------------------------------------

// The latch is per identity: after a clone (a new server_uuid) that left
// the primary keyless again, its sidecar bootstraps the new identity's
// key instead of reporting the old identity's failed bootstrap.
func TestKeyringAgent_BootstrapLatchResetsOnANewServerUUID(t *testing.T) {
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	f.mysql.rotateStoresNoKey = true
	f.agent.tick(context.Background())
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d, want 1 before the identity changes", got)
	}
	f.mysql.serverUUID = testPreviousUUID
	f.mysql.rotateStoresNoKey = false
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 2 {
		t.Fatalf("rotate calls = %d after server_uuid changed, want 2", got)
	}
	if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey || st.LastError != "" {
		t.Fatalf("after the new identity's bootstrap: InnoDBMasterKey=%s LastError=%q", fmtVerdict(st.InnoDBMasterKey), st.LastError)
	}
}

// A bootstrap that gave the server a usable key releases the latch: a
// later loss of the key (the keyring reseeded without it) is a new need.
func TestKeyringAgent_BootstrapLatchResetsOnceTheKeyIsUsable(t *testing.T) {
	keyless := keyringDocument(binlogKeys(testServerUUID)...)
	f := primaryFixture(t, keyless)
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d, want 1", got)
	}
	f.agent.tick(context.Background()) // observes the usable key
	if err := os.WriteFile(f.keyring, keyless, 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 2 {
		t.Fatalf("rotate calls = %d after the key went missing again, want 2", got)
	}
}

// --- review round 2 (R4, R10) ----------------------------------------

// R4: the verdict's identity and anchors come from their own read, made
// first: a coverage sample that times out (a slow tenant-tablespace count
// on a large instance) no longer leaves the verdict unknown.
func TestKeyringAgent_MasterKeyVerdictSurvivesASlowCoverageSample(t *testing.T) {
	donor := keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testPreviousUUID))...)
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true
	f.mysql.anchors = noAnchorCoverage(true) // the mysql tablespace is encrypted
	f.mysql.coverageErr = context.DeadlineExceeded
	if err := os.WriteFile(f.keyring, donor, 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey || st.ServerUUID != testServerUUID {
		t.Fatalf("with the coverage sample failing: InnoDBMasterKey=%s ServerUUID=%q, want true and the identity",
			fmtVerdict(st.InnoDBMasterKey), st.ServerUUID)
	}
	if f.mysql.identityAfterCoverage.Load() {
		t.Fatal("the identity was read after the coverage sample")
	}
}

// R10: a failed bootstrap's backoff belongs to the identity it was
// attempted for: a new server_uuid (a clone) that is still keyless is
// bootstrapped at once, not after the old identity's retry interval.
func TestKeyringAgent_BootstrapBackoffResetsOnANewServerUUID(t *testing.T) {
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	f.agent.now = func() time.Time { return now }
	f.mysql.rotateErr = errors.New("ERROR 1290")
	f.agent.tick(context.Background())
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d within the backoff, want 1", got)
	}
	f.mysql.serverUUID = testPreviousUUID
	f.mysql.rotateErr = nil
	now = now.Add(time.Second)
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 2 {
		t.Fatalf("rotate calls = %d after server_uuid changed, want 2", got)
	}
}

// --- review round 3 (S2, S4) ------------------------------------------

// S4: a coverage sample that spends the view's deadline does not leave
// the primary's read_only probe without one: the bootstrap still runs.
func TestKeyringAgent_ReadOnlyProbeHasItsOwnBound(t *testing.T) {
	restore := keyringViewTimeout
	keyringViewTimeout = 50 * time.Millisecond
	t.Cleanup(func() { keyringViewTimeout = restore })
	f := primaryFixture(t, keyringDocument(binlogKeys(testServerUUID)...))
	f.mysql.anchors = noAnchorCoverage(false)
	f.mysql.coverageHangs = true
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d after a coverage sample that timed out, want 1", got)
	}
}

// S2: a server that restarts between the identity read and the keyring
// file read (a clone's restart changes both) is not judged with one
// identity and the other's keyring: the identity is read again after the
// file, and a change leaves the verdict and the identity unknown.
func TestKeyringStatus_IdentityChangeDuringTheSampleIsUnknown(t *testing.T) {
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = true
	if err := os.WriteFile(f.keyring, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...), 0o600); err != nil {
		t.Fatal(err)
	}
	f.mysql.uuidSequence = []string{testServerUUID, testPreviousUUID}
	f.agent.tick(context.Background())
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey != nil || st.ServerUUID != "" {
		t.Fatalf("identity changed during the sample: InnoDBMasterKey=%s ServerUUID=%q, want both unknown", fmtVerdict(st.InnoDBMasterKey), st.ServerUUID)
	}
	if !strings.Contains(st.LastError, "identity changed during the sample") {
		t.Errorf("LastError = %q", st.LastError)
	}
	f.agent.tick(context.Background()) // the sequence is spent: the identity is stable again
	if st := f.agent.Snapshot(); st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey {
		t.Fatalf("stable identity: InnoDBMasterKey=%s, want true", fmtVerdict(st.InnoDBMasterKey))
	}
}
