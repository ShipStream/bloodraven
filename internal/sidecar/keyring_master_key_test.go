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

// primaryFixture is an agent on the operator-named primary: writable
// MySQL, writable (unsealed) keyring, escrow armed.
func primaryFixture(t *testing.T, doc []byte) *agentFixture {
	t.Helper()
	f := newAgentFixture(t, nil)
	f.mysql.readOnly = false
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
		evidence internalmysql.InnoDBMasterKeyEvidence
	}{
		{
			name:     "own key",
			doc:      keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...),
			evidence: internalmysql.InnoDBMasterKeyEvidence{ServerUUID: testServerUUID},
		},
		{
			// A clone recipient of a donor whose mysql tablespace is
			// encrypted keeps using the donor's key.
			name:     "donor key in use",
			doc:      keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testPreviousUUID))...),
			evidence: internalmysql.InnoDBMasterKeyEvidence{ServerUUID: testServerUUID, EncryptionInUse: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := primaryFixture(t, tc.doc)
			f.mysql.evidence = tc.evidence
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
		{"evidence unknown", func(f *agentFixture) { f.mysql.evidenceErr = errors.New("gone") }},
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
	f.mysql.coverage = &KeyringCoverage{SystemTablespaceEncrypted: new(false)}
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
	st = f.agent.Snapshot() // no tick in between
	if st.InnoDBMasterKey == nil || !*st.InnoDBMasterKey || st.Digest != digestOf(withKey) {
		t.Fatalf("after MySQL stored a key: InnoDBMasterKey=%v digest=%s", st.InnoDBMasterKey, st.Digest)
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
	f.mysql.evidenceErr = errors.New("connection refused")
	f.agent.tick(context.Background())
	st := f.agent.Snapshot()
	if st.InnoDBMasterKey != nil {
		t.Fatalf("after MySQL stopped answering: InnoDBMasterKey = %v, want unknown", *st.InnoDBMasterKey)
	}
	if st.ServerUUID != testServerUUID {
		t.Errorf("ServerUUID = %q, want the last identity reached", st.ServerUUID)
	}
	if !strings.Contains(st.LastError, "innodb master key evidence") {
		t.Errorf("LastError = %q", st.LastError)
	}
}

// The two fields keep the operator's wire names.
func TestKeyringStatus_MasterKeyFieldsDecodeOnTheOperatorSide(t *testing.T) {
	usable := false
	raw, err := json.Marshal(KeyringStatus{Enabled: true, ServerUUID: testServerUUID, InnoDBMasterKey: &usable})
	if err != nil {
		t.Fatal(err)
	}
	var got internalmysql.KeyringStatus
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.ServerUUID != testServerUUID || got.InnoDBMasterKey == nil || *got.InnoDBMasterKey {
		t.Fatalf("decoded %s as ServerUUID=%q InnoDBMasterKey=%v", raw, got.ServerUUID, got.InnoDBMasterKey)
	}
	raw, err = json.Marshal(KeyringStatus{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("innodbMasterKey")) || bytes.Contains(raw, []byte("serverUUID")) {
		t.Errorf("unknown fields were sent: %s", raw)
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
	f.mysql.coverage = &KeyringCoverage{SystemTablespaceEncrypted: new(false)}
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
	f.mysql.coverage = &KeyringCoverage{SystemTablespaceEncrypted: new(false)}
	f.mysql.readOnly = false
	if err := os.WriteFile(f.keyring, keyringDocument(append(binlogKeys(testServerUUID), innodbKey(testServerUUID))...), 0o600); err != nil {
		t.Fatal(err)
	}
	f.agent.tick(context.Background())
	if got := f.mysql.encryptCalls.Load(); got != 1 {
		t.Fatalf("encrypt calls = %d, want 1", got)
	}
}
