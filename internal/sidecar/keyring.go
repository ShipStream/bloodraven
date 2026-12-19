package sidecar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shipstream/bloodraven/internal/metrics"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// KeyringAgent escrows the local MySQL keyring file to the operator.
//
// Bloodraven runs encrypted sites in one of two renderings. Sealed sites
// project the keyring read-only from a Kubernetes Secret, so nothing can
// change and the agent only reports the live digest as a drift check.
// Unsealed sites — initial bootstrap, a CLONE INSTANCE recipient, or an
// admin-triggered rotation — run the keyring on a memory-backed
// emptyDir, and the agent is responsible for getting every byte MySQL
// writes there into durable escrow.
//
// The agent never decides that escrow is "good enough". It retries until
// the operator confirms the exact digest it observed, and the operator
// refuses to seal (and therefore refuses to consider the site protected)
// until that confirmation matches what it independently reads back from
// the escrow Secret.
type KeyringAgent struct {
	cfg    *KeyringConfig
	mysql  keyringQuerier
	logger *slog.Logger

	// identity, mirrored from the sidecar Config so the operator can
	// route the push to the right failover group and site.
	namespace string
	group     string
	site      string

	httpClient *http.Client

	mu     sync.Mutex
	status KeyringStatus

	// rotated records that this process already issued the rotation
	// statement. Rotation is idempotent from a safety standpoint (an
	// extra rotation only rewraps tablespace keys again), so a sidecar
	// restart re-running it is harmless — this flag just avoids doing it
	// on every poll tick.
	rotated bool

	// topology is the operator-authoritative active-site cache shared
	// with the fencing monitor. Replicated DDL (system tablespace
	// encryption) and the InnoDB master key bootstrap must run only on
	// that site. Nil means "unknown" and fail-closes those writes.
	topology *TopologyCache

	// evidence is what the last tick learned about the server's InnoDB
	// master key, nil before MySQL first answers and after its identity
	// read fails. Guarded by mu.
	evidence *masterKeyEvidence

	// The InnoDB master key bootstrap on the primary (refreshMySQLView).
	// Only the tick goroutine touches these.
	//
	// bootstrapUUID is the server_uuid of the last bootstrap attempt,
	// failed or not. bootstrapRotated: this process already rotated once
	// to bootstrap that identity's key. It does not rotate again for it: a
	// rotation that did not give the server a usable key will not do so
	// when repeated, and every rotation rewraps the primary's tablespace
	// keys. Another server_uuid (a clone) resets the latch and the backoff
	// of a failed attempt, since its need is a new one; a usable key
	// resets the latch.
	bootstrapRotated bool
	bootstrapUUID    string
	// bootstrapErr is the last failed attempt and bootstrapAttemptAt its
	// time: a failure is retried at most once per
	// masterKeyBootstrapRetryInterval.
	bootstrapErr       error
	bootstrapAttemptAt time.Time
	// bootstrapUnusableLogged and systemTablespaceSkipLogged log each of
	// these persistent conditions once until it clears.
	bootstrapUnusableLogged    bool
	systemTablespaceSkipLogged bool

	// now is the clock of the bootstrap backoff and of the evidence's
	// age; nil is time.Now.
	now func() time.Time

	// fence is the fencing monitor's view (WithFenceState): the agent's own
	// rotations wait while it holds them, and report themselves to it.
	// heldLogged is the hold last logged, so each is logged once. Tick
	// goroutine only.
	fence      FenceStateView
	heldLogged string
}

// FenceStateView is what the keyring agent needs from the fencing
// monitor (FencingMonitor implements it). A master key rotation must not
// start while the sidecar owes a fence: on a writable server the fence
// write would time out behind the rotation and end in a kill of mysqld,
// and on a read-only one it would wait for the rotation's end.
type FenceStateView interface {
	// RotationHold is why a rotation must not start now ("" when it may):
	// a fence reason, a demotion of this site, an armed safety net, or a
	// self-fence.
	RotationHold() string
	// BeginRotation and EndRotation bracket a rotation this agent runs.
	BeginRotation()
	EndRotation()
}

// errRotationHeld reports a rotation the agent did not start because the
// fencing monitor holds it (FenceStateView.RotationHold).
var errRotationHeld = errors.New("master key rotation held while a fence is owed")

// rotationHold returns errRotationHeld, with the hold, when the monitor
// holds rotations, and logs each hold once. what names the rotation.
func (a *KeyringAgent) rotationHold(what string) error {
	if a.fence == nil {
		return nil
	}
	hold := a.fence.RotationHold()
	if hold == "" {
		a.heldLogged = ""
		return nil
	}
	if a.heldLogged != hold {
		a.heldLogged = hold
		a.logger.Info("keyring: master key rotation held while a fence is owed",
			"site", a.site, "rotation", what, "reason", hold)
	}
	return fmt.Errorf("%w (%s)", errRotationHeld, hold)
}

// rotate runs the agent's master key rotation, bracketed for the monitor.
func (a *KeyringAgent) rotate(ctx context.Context) error {
	if a.fence != nil {
		a.fence.BeginRotation()
		defer a.fence.EndRotation()
	}
	return a.mysql.RotateInnoDBMasterKey(ctx)
}

// masterKeyEvidence is one sample of what the InnoDB master key verdict
// rests on (sampleMasterKey): the server's identity, whether a durable
// encryption anchor exists (internalmysql.InnoDBMasterKeyUsable), and the
// keyring bytes read between two identity reads that agreed. The verdict
// is reported only for those same bytes: bytes read later may come from a
// restarted server (a clone's restart changes both server_uuid and the
// keyring), which the identity read before them does not describe.
type masterKeyEvidence struct {
	serverUUID string
	// anchor: the `mysql` tablespace, the redo log or the undo log is
	// encrypted. Nil when the server did not report the log settings, or
	// the two reads disagreed.
	anchor *bool
	// fileSum is the SHA-256 of the keyring bytes sampled; hasFile is
	// false when the file could not be read.
	fileSum [sha256.Size]byte
	hasFile bool
	// at is when the sample started. A verdict on evidence older than
	// masterKeyEvidenceMaxAge polls is not reported.
	at time.Time
}

// masterKeyEvidenceMaxAge is how many poll intervals the evidence stays
// usable for the InnoDBMasterKey verdict.
const masterKeyEvidenceMaxAge = 3

// masterKeyBootstrapRetryInterval bounds how often a failed InnoDB master
// key bootstrap is retried on the primary.
const masterKeyBootstrapRetryInterval = time.Minute

// errBootstrapNoUsableKey is reported while the bootstrap rotation
// succeeded but the server still has no usable InnoDB master key.
var errBootstrapNoUsableKey = errors.New("bootstrap rotated but no usable InnoDB master key appeared")

// errSystemTablespaceNoUsableKey is reported instead of running ALTER
// TABLESPACE mysql ENCRYPTION='Y' against a sealed keyring that holds no
// usable InnoDB master key: the statement needs a key it cannot store.
var errSystemTablespaceNoUsableKey = errors.New("system tablespace encryption skipped: the keyring is sealed and the server has no usable InnoDB master key")

// KeyringConfig is the operator-supplied keyring wiring, parsed from
// environment variables. Nil when encryption-at-rest is disabled for the
// failover group.
type KeyringConfig struct {
	// Path is the absolute path of the keyring data file.
	Path string

	// EscrowArmed is true when this pod renders an unsealed keyring and
	// the agent must push changes to the operator. False on sealed pods,
	// where the agent only reports status.
	EscrowArmed bool

	// TokenFile holds the per-site bearer token the operator issued for
	// escrow pushes. Only mounted on unsealed pods.
	TokenFile string

	// EscrowURL is the operator's TLS-only keyring escrow endpoint.
	EscrowURL string

	// EscrowCAFile contains the CA that issued the operator escrow
	// listener's certificate.
	EscrowCAFile string

	// Rotate asks the agent to issue ALTER INSTANCE ROTATE INNODB MASTER
	// KEY once MySQL is reachable. Only ever set together with
	// EscrowArmed — rotating against a read-only keyring fails at the
	// engine level, which is exactly the protection sealing provides.
	//
	// Deprecated: an operator from the release that fixed issue #393
	// rotates a replica itself (its sidecar's statement ran under
	// super_read_only=ON, which MySQL refuses, whenever the safety net
	// fenced the replica first) and no longer sets
	// BLOODRAVEN_KEYRING_ROTATE. The path stays, unchanged, for an older
	// operator during a rollback, and goes in the next minor release.
	Rotate bool

	// EncryptSystemTablespace asks the agent to run
	// `ALTER TABLESPACE mysql ENCRYPTION='Y'` when it observes the
	// system tablespace still in the clear.
	//
	// default_table_encryption does not cover the `mysql` tablespace, so
	// without this the data dictionary — every schema, table, and column
	// name — stays readable on a stolen PVC even though the row data is
	// encrypted. The statement needs a usable InnoDB master key: with one
	// it works against a sealed, read-only keyring; without one InnoDB
	// must create a key, which a sealed keyring refuses (error 1533,
	// issue #175), so the agent skips it there.
	EncryptSystemTablespace bool

	// PollInterval is how often the agent re-checks the keyring file.
	PollInterval time.Duration
}

// KeyringComponentStatus mirrors performance_schema.keyring_component_status.
type KeyringComponentStatus struct {
	Name     string `json:"name,omitempty"`
	Status   string `json:"status,omitempty"`
	DataFile string `json:"dataFile,omitempty"`
	ReadOnly bool   `json:"readOnly"`
}

// KeyringCoverage is what the instance actually reports about
// encryption, as opposed to what my.cnf asked for. A flag is omitted when
// the instance did not report it (no row, or NULL): unknown is never
// reported as false.
type KeyringCoverage struct {
	SystemTablespaceEncrypted *bool `json:"systemTablespaceEncrypted,omitempty"`
	UnencryptedTablespaces    int64 `json:"unencryptedTablespaces"`
	RedoLogEncrypted          *bool `json:"redoLogEncrypted,omitempty"`
	UndoLogEncrypted          *bool `json:"undoLogEncrypted,omitempty"`
	BinlogEncrypted           *bool `json:"binlogEncrypted,omitempty"`
}

// KeyringStatus is the sidecar's /keyring/status payload. It must stay
// wire-compatible with mysql.KeyringStatus on the operator side.
type KeyringStatus struct {
	Enabled     bool   `json:"enabled"`
	Path        string `json:"path,omitempty"`
	Present     bool   `json:"present"`
	Size        int64  `json:"size"`
	Digest      string `json:"digest,omitempty"`
	EscrowArmed bool   `json:"escrowArmed"`

	EscrowedDigest  string     `json:"escrowedDigest,omitempty"`
	EscrowedVersion int32      `json:"escrowedVersion,omitempty"`
	EscrowedSecret  string     `json:"escrowedSecret,omitempty"`
	LastEscrowAt    *time.Time `json:"lastEscrowAt,omitempty"`
	LastError       string     `json:"lastError,omitempty"`

	// RotateRequested, RotateDone and RotateError report the sidecar's own
	// rotation (Rotate).
	//
	// Deprecated: an operator that rotates replicas itself (issue #393)
	// reads none of them; they are kept for an older operator during a
	// rollback and go in the next minor release.
	RotateRequested bool   `json:"rotateRequested"`
	RotateDone      bool   `json:"rotateDone"`
	RotateError     string `json:"rotateError,omitempty"`

	Component *KeyringComponentStatus `json:"component,omitempty"`
	Coverage  *KeyringCoverage        `json:"coverage,omitempty"`

	// ServerUUID is the server's @@server_uuid as the last tick read it;
	// empty before it answers and after that read fails.
	ServerUUID string `json:"serverUUID,omitempty"`
	// InnoDBMasterKey reports whether the server has an InnoDB master key
	// it can keep using once the keyring is sealed
	// (internalmysql.InnoDBMasterKeyUsable), computed from the same
	// keyring bytes as Digest. Nil when unknown: MySQL has not answered,
	// its last answer failed or is older than masterKeyEvidenceMaxAge
	// polls, or the file is not a keyring document.
	InnoDBMasterKey *bool `json:"innodbMasterKey,omitempty"`
	// InnoDBMasterKeyReported is always true from an agent that reports
	// InnoDBMasterKey, so the operator can tell "unknown" (nil from this
	// agent) from a sidecar that predates the verdict (field absent).
	InnoDBMasterKeyReported bool `json:"innodbMasterKeyReported"`
}

// keyringQuerier is the MySQL surface the keyring agent needs. Kept
// separate from mysqlQuerier so the many existing sidecar test fakes
// don't have to grow methods they never exercise.
type keyringQuerier interface {
	KeyringComponentStatus(ctx context.Context) (*KeyringComponentStatus, error)
	EncryptionCoverage(ctx context.Context) (*KeyringCoverage, error)
	RotateInnoDBMasterKey(ctx context.Context) error
	EncryptSystemTablespace(ctx context.Context) error
	IsReadOnly(ctx context.Context) (bool, error)
	MasterKeyIdentity(ctx context.Context) (masterKeyIdentity, error)
}

// masterKeyIdentity is the one read the InnoDB master key verdict needs
// from MySQL besides the keyring file: the server's identity and the
// durable encryption anchors (internalmysql.InnoDBMasterKeyEvidence's
// EncryptionInUse). A flag is nil when MySQL did not report it; a missing
// `mysql` tablespace row is not encrypted.
type masterKeyIdentity struct {
	ServerUUID                string
	RedoLogEncrypted          *bool
	UndoLogEncrypted          *bool
	SystemTablespaceEncrypted *bool
}

// masterKeyIdentityTimeout bounds MasterKeyIdentity on its own.
const masterKeyIdentityTimeout = 2 * time.Second

// readOnlyProbeTimeout bounds the primary's read_only probe before a
// keyring write, on its own.
const readOnlyProbeTimeout = 2 * time.Second

// keyringViewTimeout bounds the component status and coverage sample of a
// tick; tests shorten it.
var keyringViewTimeout = 5 * time.Second

// escrowRequest is the POST body the agent sends to the operator.
// Wire-compatible with controller.KeyringEscrowRequest.
type escrowRequest struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	Site      string `json:"site"`
	Digest    string `json:"digest"`
	Keyring   string `json:"keyring"` // base64
}

// escrowResponse is the operator's reply.
type escrowResponse struct {
	Version int32  `json:"version"`
	Digest  string `json:"digest"`
	Secret  string `json:"secret"`
}

// NewKeyringAgent builds an agent. cfg must be non-nil.
func NewKeyringAgent(cfg *KeyringConfig, sidecarCfg *Config, mysql keyringQuerier, logger *slog.Logger) (*KeyringAgent, error) {
	httpClient := &http.Client{Timeout: 10 * time.Second}
	if cfg.EscrowArmed {
		var err error
		httpClient, err = newEscrowHTTPClient(cfg.EscrowURL, cfg.EscrowCAFile)
		if err != nil {
			return nil, err
		}
	}
	return &KeyringAgent{
		cfg:        cfg,
		mysql:      mysql,
		logger:     logger,
		namespace:  sidecarCfg.PodNamespace,
		group:      sidecarCfg.FailoverGroup,
		site:       sidecarCfg.MySite,
		httpClient: httpClient,
		status: KeyringStatus{
			Enabled:         true,
			Path:            cfg.Path,
			EscrowArmed:     cfg.EscrowArmed,
			RotateRequested: cfg.Rotate,

			InnoDBMasterKeyReported: true,
		},
	}, nil
}

// WithFenceState attaches the fencing monitor's view. Call once after
// construction and before Run. Returns the receiver. Without it rotations
// are never held (tests that need no monitor).
func (a *KeyringAgent) WithFenceState(v FenceStateView) *KeyringAgent {
	a.fence = v
	return a
}

// WithTopology attaches the shared operator-authoritative active-site
// cache. Call once after construction and before Run. Returns the
// receiver so it can be chained. A nil cache leaves replicated keyring
// writes fail-closed.
func (a *KeyringAgent) WithTopology(cache *TopologyCache) *KeyringAgent {
	a.topology = cache
	return a
}

// isAuthoritativePrimary reports whether the operator currently names
// this site as the active primary. Unknown (nil cache or empty
// ActiveSite) is not authority — MySQL coming up writable after a pod
// roll is not enough to issue replicated DDL.
func (a *KeyringAgent) isAuthoritativePrimary() bool {
	if a.topology == nil {
		return false
	}
	snap := a.topology.Snapshot()
	return snap.ActiveSite != "" && snap.ActiveSite == a.site
}

func newEscrowHTTPClient(rawURL, caFile string) (*http.Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ESCROW_URL must be an https URL")
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read escrow CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ESCROW_CA_FILE contains no valid certificates")
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		}},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return fmt.Errorf("escrow redirects are not allowed")
		},
	}, nil
}

// Snapshot returns the current status for /keyring/status. The keyring
// file is read again for it: the operator seals a site against the
// escrowed copy once the digest reported here matches it, and a digest
// left over from the last tick (up to PollInterval old) can predate a
// change MySQL just made. A clone recipient's post-clone restart stores a
// new binary log key; sealing on the pre-restart digest leaves mysqld
// unable to open its own binary and relay logs on the sealed restart.
func (a *KeyringAgent) Snapshot() KeyringStatus {
	raw, err := os.ReadFile(a.cfg.Path)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.observeKeyringFileLocked(raw, err)
	return a.status
}

// observeKeyringFileLocked records the result of reading the keyring file
// and returns its digest ("" when there is none or it holds no keys).
// InnoDBMasterKey is computed from the same bytes, so the operator never
// pairs a digest with a verdict about other bytes. Callers hold a.mu.
func (a *KeyringAgent) observeKeyringFileLocked(raw []byte, err error) string {
	if err != nil {
		a.status.Present = false
		a.status.Size = 0
		a.status.Digest = ""
		a.status.InnoDBMasterKey = nil
		if !errors.Is(err, os.ErrNotExist) {
			a.status.LastError = fmt.Sprintf("read keyring: %v", err)
		} else {
			a.status.LastError = ""
		}
		return ""
	}
	digest := ""
	if len(raw) > 0 && !emptyKeyringDocument(raw) {
		sum := sha256.Sum256(raw)
		digest = "sha256:" + hex.EncodeToString(sum[:])
	}
	a.status.Present = true
	a.status.Size = int64(len(raw))
	a.status.Digest = digest
	a.status.InnoDBMasterKey = a.masterKeyVerdictLocked(raw)
	return digest
}

// sampleMasterKey takes one bracketed sample of the InnoDB master key
// evidence: the server's identity, the keyring file, the identity again,
// each identity read under its own bound (masterKeyIdentityTimeout, off
// the coverage sample's deadline). It is recorded only when both identity
// reads succeed and name the same server_uuid; otherwise the evidence and
// the reported server_uuid are forgotten, so the verdict is unknown
// rather than pairing one identity with another's keyring. It returns the
// server_uuid and the verdict for the sampled bytes.
func (a *KeyringAgent) sampleMasterKey(ctx context.Context) (string, *bool, error) {
	start := a.clock()
	readID := func() (masterKeyIdentity, error) {
		idCtx, cancel := context.WithTimeout(ctx, masterKeyIdentityTimeout)
		defer cancel()
		return a.mysql.MasterKeyIdentity(idCtx)
	}
	before, beforeErr := readID()
	var raw []byte
	var readErr error
	if beforeErr == nil {
		raw, readErr = os.ReadFile(a.cfg.Path)
	}
	var after masterKeyIdentity
	var afterErr error
	if beforeErr == nil {
		after, afterErr = readID()
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	var err error
	switch {
	case beforeErr != nil || afterErr != nil:
		err = fmt.Errorf("innodb master key evidence: %w", errors.Join(beforeErr, afterErr))
	case before.ServerUUID == "" || before.ServerUUID != after.ServerUUID:
		err = fmt.Errorf("innodb master key evidence: the server's identity changed during the sample (%q, then %q)",
			before.ServerUUID, after.ServerUUID)
	}
	if err != nil {
		a.evidence = nil
		a.status.ServerUUID = ""
		return "", nil, err
	}
	ev := &masterKeyEvidence{serverUUID: before.ServerUUID, at: start}
	if b, f := durableEncryptionAnchor(before), durableEncryptionAnchor(after); b != nil && f != nil && *b == *f {
		ev.anchor = b
	}
	if readErr == nil {
		ev.fileSum, ev.hasFile = sha256.Sum256(raw), true
	}
	a.evidence = ev
	a.status.ServerUUID = ev.serverUUID
	if !ev.hasFile {
		return ev.serverUUID, nil, nil
	}
	return ev.serverUUID, a.masterKeyVerdictLocked(raw), nil
}

// durableEncryptionAnchor reports whether the server has a durable
// encryption anchor (the `mysql` tablespace, the redo log or the undo log
// encrypted; internalmysql.InnoDBMasterKeyEvidence.EncryptionInUse). Nil
// when it cannot tell. A missing `mysql` tablespace row counts as not
// encrypted.
func durableEncryptionAnchor(id masterKeyIdentity) *bool {
	if isTrue(id.SystemTablespaceEncrypted) || isTrue(id.RedoLogEncrypted) || isTrue(id.UndoLogEncrypted) {
		return new(true)
	}
	if id.RedoLogEncrypted == nil || id.UndoLogEncrypted == nil {
		return nil
	}
	return new(false)
}

// masterKeyVerdictLocked is the InnoDBMasterKey status of the keyring
// document raw given the stored evidence: nil when the evidence is
// missing, older than masterKeyEvidenceMaxAge polls or about other bytes
// than raw (the file changed since the sample), or the verdict is
// unknown. Without the anchor it is still known at both ends: a key of
// the server's own server_uuid is usable whatever the anchor says, and a
// document with no InnoDB master key at all has none. Callers hold a.mu.
func (a *KeyringAgent) masterKeyVerdictLocked(raw []byte) *bool {
	ev := a.evidence
	if ev == nil || a.clock().Sub(ev.at) > masterKeyEvidenceMaxAge*a.pollInterval() ||
		!ev.hasFile || sha256.Sum256(raw) != ev.fileSum {
		return nil
	}
	if ev.anchor == nil {
		anyKey, ok := internalmysql.KeyringDocumentHasInnoDBKey(raw, "")
		own, _ := internalmysql.KeyringDocumentHasInnoDBKey(raw, ev.serverUUID)
		switch {
		case !ok:
			return nil
		case own:
			return new(true)
		case !anyKey:
			return new(false)
		}
		return nil
	}
	usable, known := internalmysql.InnoDBMasterKeyUsable(raw, ev.serverUUID, *ev.anchor)
	if !known {
		return nil
	}
	return &usable
}

func (a *KeyringAgent) pollInterval() time.Duration {
	if a.cfg.PollInterval > 0 {
		return a.cfg.PollInterval
	}
	return 5 * time.Second
}

func (a *KeyringAgent) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

// Run drives the agent until ctx is cancelled.
func (a *KeyringAgent) Run(ctx context.Context) {
	ticker := time.NewTicker(a.pollInterval())
	defer ticker.Stop()

	a.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.tick(ctx)
		}
	}
}

func (a *KeyringAgent) tick(ctx context.Context) {
	// Rotation first: it is the thing that changes the file, and doing
	// it before the read means the same tick escrows the result.
	if a.cfg.Rotate && a.cfg.EscrowArmed && !a.rotated && a.rotationHold("requested") == nil {
		rotCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := a.rotate(rotCtx)
		cancel()
		if err != nil {
			// Tracked separately from LastError so a subsequent
			// successful escrow does not erase the fact that the
			// rotation itself failed — the admin still needs to know.
			a.mu.Lock()
			a.status.RotateError = fmt.Sprintf("rotate innodb master key: %v", err)
			a.mu.Unlock()
			a.logger.Error("keyring rotation failed", "error", err, "site", a.site)
			metrics.KeyringRotationsTotal.WithLabelValues(a.group, a.site, "failure").Inc()
			// Fall through: even a failed rotation may have written the
			// keyring, so we still want to escrow whatever is on disk.
		} else {
			a.rotated = true
			a.mu.Lock()
			a.status.RotateDone = true
			a.status.RotateError = ""
			a.mu.Unlock()
			a.logger.Info("rotated innodb master key", "site", a.site)
			metrics.KeyringRotationsTotal.WithLabelValues(a.group, a.site, "success").Inc()
		}
	}

	// Sample MySQL and perform the system-tablespace fix-up before reading
	// the keyring. ALTER TABLESPACE may add a master key; escrowing bytes
	// captured before that statement can make the next sealed restart
	// unrecoverable even though the operator verified the stale digest.
	viewErr := a.refreshMySQLView(ctx)

	raw, err := os.ReadFile(a.cfg.Path)
	a.mu.Lock()
	digest := a.observeKeyringFileLocked(raw, err)
	alreadyEscrowed := a.status.EscrowedDigest == digest && digest != ""
	a.mu.Unlock()
	if err != nil {
		return
	}

	if !a.cfg.EscrowArmed || digest == "" || alreadyEscrowed {
		a.setOperationalError(viewErr)
		return
	}
	pushErr := a.push(ctx, raw, digest)
	a.setOperationalError(errors.Join(viewErr, pushErr))
	if pushErr != nil {
		a.logger.Warn("keyring escrow push failed, will retry",
			"error", pushErr, "site", a.site, "digest", digest)
		metrics.KeyringEscrowPushesTotal.WithLabelValues(a.group, a.site, "failure").Inc()
		return
	}
	metrics.KeyringEscrowPushesTotal.WithLabelValues(a.group, a.site, "success").Inc()
}

// emptyKeyringDocument recognizes the valid bootstrap file written by
// keyring-init before MySQL has created any keys. It must not be escrowed:
// sealing a pod against this document leaves encrypted redo/binlogs without
// a recoverable master key on the next restart.
//
// Unknown or malformed content is not classified as empty here. MySQL owns
// the on-disk format, and refusing a future valid format would strand an
// otherwise healthy site; the sealed restart and component-status checks
// remain the final validation.
func emptyKeyringDocument(raw []byte) bool {
	var doc struct {
		Elements *[]json.RawMessage `json:"elements"`
	}
	return json.Unmarshal(raw, &doc) == nil && doc.Elements != nil && len(*doc.Elements) == 0
}

// refreshMySQLView samples the keyring component status and the
// encryption coverage. Failures are recorded but never fatal: MySQL may
// simply not be up yet, and the escrow path must not depend on it.
func (a *KeyringAgent) refreshMySQLView(ctx context.Context) error {
	if a.mysql == nil {
		return nil
	}
	// The InnoDB master key verdict's own sample comes first, under its
	// own bounds: identity and durable anchors in one cheap query, around
	// the keyring file read. Reading the identity after the coverage
	// sample, under the same deadline, let a slow tenant-tablespace count
	// leave the verdict unknown on every tick.
	uuid, masterKey, idErr := a.sampleMasterKey(ctx)

	qCtx, cancel := context.WithTimeout(ctx, keyringViewTimeout)
	defer cancel()

	comp, err := a.mysql.KeyringComponentStatus(qCtx)
	if err != nil {
		err = fmt.Errorf("keyring component status: %w", err)
	}
	cov, coverageErr := a.mysql.EncryptionCoverage(qCtx)
	if coverageErr != nil {
		coverageErr = fmt.Errorf("encryption coverage: %w", coverageErr)
		cov = nil
	}

	a.mu.Lock()
	a.status.Component = comp
	a.status.Coverage = cov
	a.mu.Unlock()
	viewErr := errors.Join(idErr, err, coverageErr)

	// The bootstrap state is per server identity: another server_uuid (a
	// clone) starts it over, whether the last attempt rotated or failed.
	// A usable key ends the need, so a later one is new.
	if (uuid != "" && a.bootstrapUUID != "" && uuid != a.bootstrapUUID) ||
		(a.bootstrapRotated && masterKey != nil && *masterKey) {
		a.bootstrapRotated = false
		a.bootstrapUUID = ""
		a.bootstrapErr = nil
		a.bootstrapAttemptAt = time.Time{}
		a.bootstrapUnusableLogged = false
	}

	// The primary bootstraps its InnoDB master key when its keyring is
	// writable and the server is known to have no usable one. Without it
	// the site could not be sealed (the operator's seal gate), and once
	// sealed the first encrypted DDL would fail (issue #175). An empty
	// document is one case; a document holding only binary log keys
	// (redoLog and undoLog coverage off) is another.
	bootstrap := a.cfg.EscrowArmed && comp != nil && comp.Status == "Active" && !comp.ReadOnly &&
		masterKey != nil && !*masterKey
	if !bootstrap {
		a.bootstrapErr = nil
		a.bootstrapUnusableLogged = false
	}
	encryptSystem := a.cfg.EncryptSystemTablespace && cov != nil && !isTrue(cov.SystemTablespaceEncrypted)
	if !bootstrap && !encryptSystem {
		return viewErr
	}

	// Only the operator-authoritative primary may create keys or
	// rewrite tablespaces. Replicas get their key from the operator,
	// which creates it on the read-only follower without binary logging,
	// and the system tablespace from the primary's binlog. IsReadOnly()
	// alone is not enough: MySQL does not persist read_only across a pod
	// replacement, so a just-rolled replica is writable until fencing
	// finishes. Issuing ALTER TABLESPACE there plants a GTID the real
	// primary does not have.
	if !a.isAuthoritativePrimary() {
		return viewErr
	}
	// Its own bound: the coverage sample above can spend the view's.
	roCtx, roCancel := context.WithTimeout(ctx, readOnlyProbeTimeout)
	readOnly, roErr := a.mysql.IsReadOnly(roCtx)
	roCancel()
	if roErr != nil {
		return errors.Join(viewErr, fmt.Errorf("query read_only: %w", roErr))
	}
	if readOnly {
		return viewErr
	}

	if bootstrap {
		if err := a.bootstrapInnoDBMasterKey(ctx); err != nil {
			// The system tablespace waits for the key: on this writable
			// keyring ALTER TABLESPACE would create one implicitly, but
			// as replicated DDL issued around a failing bootstrap.
			return errors.Join(viewErr, err)
		}
	}

	// Close the one coverage gap that default_table_encryption cannot:
	// the `mysql` system tablespace holding the data dictionary. This is
	// replicated DDL, so running it on the primary carries it to the
	// replicas.
	if encryptSystem {
		// With a sealed keyring and no usable master key the statement
		// can only fail (error 1533): InnoDB would have to store a new
		// key. Skip it instead of failing on every tick.
		if comp != nil && comp.ReadOnly && masterKey != nil && !*masterKey {
			if !a.systemTablespaceSkipLogged {
				a.systemTablespaceSkipLogged = true
				a.logger.Error("not encrypting the mysql system tablespace: the keyring is sealed and has no usable innodb master key",
					"site", a.site)
			}
			return errors.Join(viewErr, errSystemTablespaceNoUsableKey)
		}
		a.systemTablespaceSkipLogged = false
		writeCtx, writeCancel := context.WithTimeout(ctx, 30*time.Second)
		err := a.mysql.EncryptSystemTablespace(writeCtx)
		writeCancel()
		if err != nil {
			a.logger.Warn("could not encrypt the mysql system tablespace", "error", err, "site", a.site)
			return errors.Join(viewErr, fmt.Errorf("encrypt system tablespace: %w", err))
		}
		a.logger.Info("encrypted the mysql system tablespace", "site", a.site)
	}
	return viewErr
}

// bootstrapInnoDBMasterKey gives the writable primary an InnoDB master key
// with an unlogged ALTER INSTANCE ROTATE INNODB MASTER KEY (the key is per
// instance and must not replicate). It rotates at most once per process,
// retries a failed attempt at most once per
// masterKeyBootstrapRetryInterval, and checks afterwards that the server
// has a usable key. It is not an admin rotation and is not counted in
// KeyringRotationsTotal.
func (a *KeyringAgent) bootstrapInnoDBMasterKey(ctx context.Context) error {
	if a.bootstrapRotated {
		// Still needed after the rotation: rotating again cannot help.
		a.reportBootstrapUnusable()
		return errBootstrapNoUsableKey
	}
	if a.bootstrapErr != nil && a.clock().Sub(a.bootstrapAttemptAt) < masterKeyBootstrapRetryInterval {
		return a.bootstrapErr
	}
	// Not an attempt: nothing is recorded, and the next tick asks again.
	if err := a.rotationHold("bootstrap"); err != nil {
		return fmt.Errorf("bootstrap innodb master key: %w", err)
	}
	a.bootstrapAttemptAt = a.clock()
	a.mu.Lock()
	if a.evidence != nil {
		a.bootstrapUUID = a.evidence.serverUUID
	}
	a.mu.Unlock()
	writeCtx, writeCancel := context.WithTimeout(ctx, 30*time.Second)
	err := a.rotate(writeCtx)
	writeCancel()
	if err != nil {
		a.bootstrapErr = fmt.Errorf("bootstrap innodb master key: %w", err)
		a.logger.Warn("could not bootstrap innodb master key", "error", err, "site", a.site)
		return a.bootstrapErr
	}
	a.bootstrapErr = nil
	a.bootstrapRotated = true

	// The post-condition, sampled again: the rotation changed the file.
	// An unknown answer is judged on the next tick, which does not rotate
	// again for this identity.
	if _, usable, _ := a.sampleMasterKey(ctx); usable != nil && !*usable {
		a.reportBootstrapUnusable()
		return errBootstrapNoUsableKey
	}
	a.logger.Info("bootstrapped innodb master key", "site", a.site)
	return nil
}

func (a *KeyringAgent) reportBootstrapUnusable() {
	if a.bootstrapUnusableLogged {
		return
	}
	a.bootstrapUnusableLogged = true
	a.logger.Error("innodb master key bootstrap rotated but the server still has no usable master key; not rotating again",
		"site", a.site)
}

// push sends the keyring to the operator and records the confirmed
// version. The operator is the only writer of escrow Secrets; the agent
// holds no Kubernetes credentials at all.
func (a *KeyringAgent) push(ctx context.Context, raw []byte, digest string) error {
	token, err := readTrimFile(a.cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("read escrow token: %w", err)
	}
	if token == "" {
		return fmt.Errorf("escrow token is empty")
	}

	body, err := json.Marshal(escrowRequest{
		Namespace: a.namespace,
		Group:     a.group,
		Site:      a.site,
		Digest:    digest,
		Keyring:   base64.StdEncoding.EncodeToString(raw),
	})
	if err != nil {
		return fmt.Errorf("marshal escrow request: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, a.cfg.EscrowURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create escrow request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("post escrow: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Drain so HTTP/1.x can reuse the connection on retry, but never
		// propagate the body into LastError. The sidecar status is copied
		// into the MysqlFailoverGroup status, and an upstream error page
		// may contain credentials, tokens, or key material. The HTTP
		// status is sufficient and safe diagnostics.
		_, _ = io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("escrow rejected with HTTP status %d", resp.StatusCode)
	}

	var out escrowResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return fmt.Errorf("decode escrow response: %w", err)
	}
	// The operator echoes the digest it actually stored. Treating a
	// mismatch as success would defeat the entire point of the gate.
	if out.Digest != digest {
		return fmt.Errorf("operator stored digest %q but we sent %q", out.Digest, digest)
	}

	a.mu.Lock()
	a.status.EscrowedDigest = out.Digest
	a.status.EscrowedVersion = out.Version
	a.status.EscrowedSecret = out.Secret
	now := time.Now().UTC()
	a.status.LastEscrowAt = &now
	a.mu.Unlock()

	a.logger.Info("keyring escrowed",
		"site", a.site, "version", out.Version, "secret", out.Secret, "digest", out.Digest)
	return nil
}

func (a *KeyringAgent) setError(msg string) {
	a.mu.Lock()
	a.status.LastError = msg
	a.mu.Unlock()
}

func (a *KeyringAgent) setOperationalError(err error) {
	if err == nil {
		a.setError("")
		return
	}
	a.setError(err.Error())
}

func envBool(name string) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("parse %s: %w", name, err)
	}
	return value, nil
}

// keyringConfigFromEnv builds the keyring wiring from the operator's env
// vars. Returns nil when encryption-at-rest is not enabled for this
// failover group.
func keyringConfigFromEnv() (*KeyringConfig, error) {
	enabled, err := envBool("BLOODRAVEN_KEYRING_ENABLED")
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, nil
	}
	path := os.Getenv("BLOODRAVEN_KEYRING_FILE")
	if path == "" {
		return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ENABLED=1 but BLOODRAVEN_KEYRING_FILE is empty")
	}

	cfg := &KeyringConfig{
		Path:         path,
		PollInterval: 5 * time.Second,
	}
	escrow, err := envBool("BLOODRAVEN_KEYRING_ESCROW")
	if err != nil {
		return nil, err
	}
	if escrow {
		cfg.EscrowArmed = true
		cfg.TokenFile = os.Getenv("BLOODRAVEN_KEYRING_TOKEN_FILE")
		if cfg.TokenFile == "" {
			return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ESCROW=1 but BLOODRAVEN_KEYRING_TOKEN_FILE is empty")
		}
		cfg.EscrowURL = strings.TrimSpace(os.Getenv("BLOODRAVEN_KEYRING_ESCROW_URL"))
		if cfg.EscrowURL == "" {
			return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ESCROW=1 but BLOODRAVEN_KEYRING_ESCROW_URL is empty")
		}
		cfg.EscrowCAFile = strings.TrimSpace(os.Getenv("BLOODRAVEN_KEYRING_ESCROW_CA_FILE"))
		if cfg.EscrowCAFile == "" {
			return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ESCROW=1 but BLOODRAVEN_KEYRING_ESCROW_CA_FILE is empty")
		}
	}
	rotate, err := envBool("BLOODRAVEN_KEYRING_ROTATE")
	if err != nil {
		return nil, err
	}
	if rotate {
		if !cfg.EscrowArmed {
			// A rotation on a sealed pod would be rejected by MySQL
			// anyway, and quietly accepting the flag would hide an
			// operator bug. Fail loudly at startup instead.
			return nil, fmt.Errorf("BLOODRAVEN_KEYRING_ROTATE=1 requires BLOODRAVEN_KEYRING_ESCROW=1")
		}
		cfg.Rotate = true
	}
	encryptSystemTablespace, err := envBool("BLOODRAVEN_KEYRING_ENCRYPT_SYSTEM_TABLESPACE")
	if err != nil {
		return nil, err
	}
	if encryptSystemTablespace {
		cfg.EncryptSystemTablespace = true
	}
	if v := os.Getenv("BLOODRAVEN_KEYRING_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("parse BLOODRAVEN_KEYRING_POLL_INTERVAL: %w", err)
		}
		cfg.PollInterval = d
	}
	return cfg, nil
}

// isTrue reports whether an optional observation is known to be true.
func isTrue(b *bool) bool {
	return b != nil && *b
}
