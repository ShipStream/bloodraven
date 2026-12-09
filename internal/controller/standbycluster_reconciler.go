package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// MysqlStandbyClusterReconciler reconciles MysqlStandbyCluster CRs.
//
// It discovers source backup artifacts (dumps and the PITR binlog archive) by
// scanning the configured object-store prefix, publishes status.discovered
// and status.pitrArchiveBindings, and stamps the BucketReadable,
// SourceConfigKnown and PITRArchiveBindingReady conditions, summarised by
// Ready. It binds each source archive it reads to the key its first verified
// scan accepted (standby_binding.go). It never contacts MySQL and creates no
// Jobs.
type MysqlStandbyClusterReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	// APIReader reads uncached: a key snapshot before it is reported
	// missing or rebuilt, and the standby during a release. Nil falls back
	// to Client (tests).
	APIReader client.Reader

	// newStoreFunc is the factory for ArchiveStore instances. Overridable
	// in tests to inject a fake store without network access. It builds the
	// plaintext store; the reconciler wraps it with each key (wrapStore).
	newStoreFunc func(ctx context.Context, cfg *sidecar.PITRConfig) (sidecar.ArchiveStore, error)
	// wrapStore wraps a store with a passphrase (nil:
	// sidecar.WrapWithEncryptionOptions, refusing plaintext). Tests
	// override it to see which key each read uses.
	wrapStore func(inner sidecar.ArchiveStore, passphrase []byte) sidecar.ArchiveStore

	// dumpMetaCache memoizes parsed dump @.json metadata keyed by the
	// object's full key. Dump directories are immutable once written, so a
	// cached parse never goes stale; this bounds each discovery scan's object
	// GETs to dumps that appeared since the previous scan instead of
	// re-reading every historical dump on every scan. Guarded by dumpMetaMu
	// because controller-runtime may run reconciles concurrently when
	// MaxConcurrentReconciles > 1.
	//
	// STEADY-STATE BOUND: once the operator has been up for one discovery
	// interval, each scan reads at most the @.json of dumps that appeared
	// since the previous scan (typically zero or one), regardless of how many
	// historical dumps live under the prefix.
	//
	// COLD-START HARDENING (WISHLIST #44, shipped): the cache starts empty, so
	// the FIRST scan after an operator restart re-reads every retained dump's
	// @.json (a GET burst proportional to the number of retained dumps). Three
	// mechanisms keep that burst safe and bounded:
	//   1. Bounded-concurrency reads — the @.json GETs fan out through an
	//      errgroup capped at standbyDumpMetaConcurrency (8), so wall time for N
	//      retained dumps is roughly tList + ceil(N/8)*RTT (single-digit seconds
	//      at the realistic scale of tens of dumps) instead of serial N*RTT.
	//   2. Work-aware adaptive read timeout — after List returns and the work
	//      size is known, the read phase gets standbyReadTimeout (perItem*work,
	//      clamped to [standbyDefaultScanTimeout, interval]) instead of a fixed
	//      30s, so a large cold start has up to the discovery interval to finish.
	//   3. Incompleteness-awareness — if the scan is cut short by a context
	//      deadline/cancel (during List or during the @.json/manifest reads), it
	//      refuses to publish a partial/wrong newest-dump selection: it preserves
	//      the previous status.discovered (last-known-good), stamps the
	//      ScanIncomplete reason, and emits no BucketScanned event. A genuine
	//      List failure (ListFailed) and a genuinely malformed @.json
	//      (MetadataUnreadable) stay distinct from ScanIncomplete.
	//
	// WORKER-OCCUPANCY TRADE-OFF: because the read-phase budget (standbyReadTimeout)
	// can grow up to the discovery interval, a very large cold-start scan can hold
	// a controller worker for up to that interval before requeueing. This is an
	// accepted trade-off at the stated scale (tens of dumps finish in single-digit
	// seconds via the bounded fan-out); correctness over freshness wins over
	// releasing the worker early on a genuinely slow endpoint.
	dumpMetaMu    sync.Mutex
	dumpMetaCache map[string]standbyDumpMeta
}

// +kubebuilder:rbac:groups=shipstream.io,resources=mysqlstandbyclusters,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=shipstream.io,resources=mysqlstandbyclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=shipstream.io,resources=mysqlstandbyclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;delete

// standbyDefaultDiscoveryInterval is used when spec.freshness is nil or
// spec.freshness.discoveryInterval is nil. Must match the CRD default.
const standbyDefaultDiscoveryInterval = 5 * time.Minute

// standbyAtJSONSuffix is the key suffix that mysqlsh writes for its dump
// metadata. Every dump directory contains exactly one "@.json" file.
const standbyAtJSONSuffix = "@.json"

// standbyDefaultScanTimeout bounds the List phase of one object-store discovery
// scan and serves as the FLOOR for the work-aware read-phase budget. The timeout
// prevents a stalled S3-compatible endpoint from tying up a controller worker
// indefinitely while still leaving normal paginated scans room to complete.
const standbyDefaultScanTimeout = 30 * time.Second

// standbyDumpMetaConcurrency caps the number of concurrent @.json GETs during a
// discovery scan. A bounded fan-out turns the cold-start GET burst (one Get per
// retained dump) from serial N*RTT into roughly ceil(N/concurrency)*RTT while
// also capping concurrent load on the object-store endpoint. 8 keeps a tens-of-
// dumps cold start to single-digit seconds without hammering the backend.
const standbyDumpMetaConcurrency = 8

// standbyPerItemScanBudget is the per-work-item time budget used to size the
// read phase of a scan (the @.json fan-out + the manifest loop). Multiplied by
// the work size (len(dumpDirs) + #manifest keys) and clamped to
// [standbyDefaultScanTimeout, interval] by standbyReadTimeout. 1s per item is a
// generous upper bound: with concurrency the reads finish far sooner, but the
// budget must not under-provision a genuinely slow endpoint and trip a false
// ScanIncomplete.
const standbyPerItemScanBudget = 1 * time.Second

// standbyMinDiscoveryInterval is the controller-side floor for the requeue
// cadence, mirroring the 30s minimum the CRD enforces on
// freshness.discoveryInterval. Applied as defense-in-depth so a value that
// slipped past admission (older client, hand-edited object) can never set
// RequeueAfter to 0 and silently stop the discovery loop.
const standbyMinDiscoveryInterval = 30 * time.Second

// Reconcile is the main reconciliation loop.
//
// Reconcile order:
//  1. Handle a binding release annotation.
//  2. Validate spec.
//  3. Recover and check the archive bindings; pick the key the scan reads
//     with (the binding's snapshot, or spec.source.decryption before one).
//  4. Resolve storage backend → ArchiveStore.
//  5. Scan the bucket prefix; bind the archive its descriptor verified.
//  6. Stamp status.discovered and status.pitrArchiveBindings.
//  7. Set BucketReadable, SourceConfigKnown, PITRArchiveBindingReady and
//     Ready.
//  8. Requeue after discoveryInterval.
func (r *MysqlStandbyClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("mysqlstandbycluster", req.NamespacedName)

	var sc v1beta1.MysqlStandbyCluster
	if err := r.Get(ctx, req.NamespacedName, &sc); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Deletion: the standby owns nothing (its key snapshots outlive it, as
	// a group's do), so it has no finalizer.
	if !sc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	switch outcome, err := r.processStandbyRelease(ctx, &sc); {
	case err != nil:
		return ctrl.Result{}, err
	case outcome == standbyReleaseConflict:
		return ctrl.Result{RequeueAfter: standbyBindingConflictRequeue}, nil
	}

	interval := standbyDefaultDiscoveryInterval
	if sc.Spec.Freshness != nil && sc.Spec.Freshness.DiscoveryInterval != nil {
		interval = sc.Spec.Freshness.DiscoveryInterval.Duration
	}
	// Defense-in-depth: the CRD enforces a 30s floor, but clamp here too so a
	// value that slipped past admission cannot set RequeueAfter to 0 (which
	// would stop scheduled discovery entirely).
	if interval < standbyMinDiscoveryInterval {
		interval = standbyMinDiscoveryInterval
	}

	// ---------------------------------------------------------------
	// Validate spec
	// ---------------------------------------------------------------
	if sc.Spec.Transport != v1beta1.StandbyTransportObjectStore {
		// The CRD admits only ObjectStore (and defaults to it); this guards
		// an object stored under an older schema.
		msg := fmt.Sprintf("transport %q is not supported; only ObjectStore is implemented", sc.Spec.Transport)
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionFalse,
			bucketReason:   v1beta1.ReasonConfigError,
			bucketMsg:      msg,
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   v1beta1.ReasonConfigError,
			sourceMsg:      "transport not ObjectStore",
		}, interval, nil, nil)
	}

	// ---------------------------------------------------------------
	// Bindings, then the storage backend
	// ---------------------------------------------------------------
	bp, err := r.newStandbyBindingPass(ctx, &sc)
	if err != nil {
		return ctrl.Result{}, err
	}
	storeCfg, storePrefix, archive, credsDir, configErr := r.buildStoreCfg(ctx, &sc, bp.read)
	if credsDir != "" {
		// Safety-net defer: keeps the tempdir clean even on unexpected
		// panics. The on-success path removes it immediately after newStore
		// returns (R-3).
		defer func() { _ = os.RemoveAll(credsDir) }()
	}
	if configErr != nil {
		logger.Error(configErr, "cannot resolve storage backend")
		r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.ReasonConfigError,
			"cannot resolve storage backend: %v", configErr)
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionFalse,
			bucketReason:   v1beta1.ReasonConfigError,
			bucketMsg:      configErr.Error(),
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   v1beta1.ReasonConfigError,
			sourceMsg:      "storage backend unresolvable",
		}, interval, nil, bp)
	}

	newStore := r.newStoreFunc
	if newStore == nil {
		newStore = sidecar.NewArchiveStore
	}

	store, err := newStore(ctx, storeCfg)
	// R-3: remove the credentials tempdir immediately after store construction
	// (success or failure) — the SDK reads the files at init and holds them in
	// memory. The defer above is the safety net; this is the primary cleanup.
	if credsDir != "" {
		_ = os.RemoveAll(credsDir)
		credsDir = "" // prevent double-removal by the defer
	}
	if err != nil {
		logger.Error(err, "failed to construct archive store")
		r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.ReasonAuthFailed,
			"failed to construct archive store: %v", err)
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionFalse,
			bucketReason:   v1beta1.ReasonAuthFailed,
			bucketMsg:      fmt.Sprintf("failed to construct archive store: %v", err),
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   v1beta1.ReasonAuthFailed,
			sourceMsg:      "store construction failed",
		}, interval, nil, bp)
	}

	// ---------------------------------------------------------------
	// Scan the bucket prefix
	// ---------------------------------------------------------------
	// scanBucket manages its own two-phase budgets derived from the parent ctx
	// and the discovery interval: a fixed List timeout, then a work-aware read
	// timeout computed after List from the discovered work size (WISHLIST #44).
	// The archive is read with the binding's key; dump metadata with
	// spec.source.decryption first, then that key (a dump key may differ).
	archiveStore := r.wrap(store, bp.read.passphrase)
	var dumpStore sidecar.ArchiveStore = store
	if len(bp.read.dumpKeys) > 0 {
		fb := standbyKeyFallbackStore{ArchiveStore: r.wrap(store, bp.read.dumpKeys[0])}
		for _, k := range bp.read.dumpKeys[1:] {
			fb.others = append(fb.others, r.wrap(store, k))
		}
		dumpStore = fb
	}
	discovered, scanErr := r.scanBucket(ctx, logger, &sc, archiveStore, dumpStore, storePrefix, archive, interval)
	if scanErr == nil {
		if err := bp.observe(ctx, discovered); err != nil {
			return ctrl.Result{}, err
		}
	}
	if scanErr != nil {
		// A context error from scanBucket means List itself was cut short by a
		// deadline/cancel (it never completed) — distinct from a genuine List
		// failure. Refuse to publish anything: preserve last-known-good
		// status.discovered, stamp ScanIncomplete, emit no BucketScanned event.
		if isContextErr(scanErr) {
			logger.Info("standby discovery scan incomplete: List did not complete before deadline",
				"prefix", storePrefix, "err", scanErr.Error())
			bucketMsg := fmt.Sprintf("bucket list did not complete before the scan deadline: %v", scanErr)
			if sc.Status.Discovered != nil && sc.Status.Discovered.LastScanTime != nil {
				bucketMsg = fmt.Sprintf("bucket list incomplete (deadline) since %s; last successful scan at %s: %v",
					metav1.Now().UTC().Format(time.RFC3339),
					sc.Status.Discovered.LastScanTime.UTC().Format(time.RFC3339),
					scanErr)
			}
			return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
				bucketReadable: metav1.ConditionFalse,
				bucketReason:   v1beta1.ReasonScanIncomplete,
				bucketMsg:      bucketMsg,
				sourceKnown:    metav1.ConditionFalse,
				sourceReason:   v1beta1.ReasonScanIncomplete,
				sourceMsg:      "bucket scan did not complete before deadline; last-known-good discovered preserved",
			}, interval, nil, bp)
		}

		// scanErr here means a fatal List failure (not a metadata parse error).
		logger.Error(scanErr, "bucket list failed", "prefix", storePrefix)
		r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.ReasonListFailed,
			"failed to list bucket at prefix %q: %v", storePrefix, scanErr)

		// R-2: surface staleness on the BucketReadable=False condition; preserve
		// status.discovered so kubectl get continues to show last-known-good values.
		bucketMsg := fmt.Sprintf("list prefix %q: %v", storePrefix, scanErr)
		if sc.Status.Discovered != nil && sc.Status.Discovered.LastScanTime != nil {
			bucketMsg = fmt.Sprintf("bucket unreadable since %s; last successful scan at %s; reason=ListFailed: %v",
				metav1.Now().UTC().Format(time.RFC3339),
				sc.Status.Discovered.LastScanTime.UTC().Format(time.RFC3339),
				scanErr)
		}
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionFalse,
			bucketReason:   v1beta1.ReasonListFailed,
			bucketMsg:      bucketMsg,
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   v1beta1.ReasonListFailed,
			sourceMsg:      "bucket not readable",
		}, interval, nil, bp)
	}

	// Incompleteness AFTER a successful List (deadline fired during the @.json
	// fan-out or the manifest loop). List DID succeed, so BucketReadable stays
	// True/ListSucceeded; but the scan saw only a partial view, so we must NOT
	// publish a possibly-wrong newest-dump selection. Preserve last-known-good
	// status.discovered, stamp SourceConfigKnown=False/ScanIncomplete, no event.
	if discovered.Incomplete {
		// Build a phase-accurate message. The dump @.json fan-out reports
		// how many candidates were read; the manifest loop runs only after every
		// dump @.json has been read, so it has no candidate ratio to report and
		// must NOT borrow the dump-candidate counters (V1: misreporting "read
		// N/N dump @.json candidates" for a manifest-phase stall misleads triage).
		phase := discovered.IncompletePhase
		if phase == "" {
			phase = "read"
		}
		cause := discovered.IncompleteCause
		if cause == "" {
			cause = "deadline"
		}
		sourceMsg := fmt.Sprintf("scan %s phase incomplete (%s); last-known-good discovered preserved", phase, cause)
		if discovered.IncompletePhase == "dump @.json" {
			sourceMsg = fmt.Sprintf("scan dump @.json phase incomplete (deadline): read %d/%d dump @.json candidates; "+
				"last-known-good discovered preserved",
				discovered.CandidatesRead, discovered.CandidatesTotal)
		}
		logger.Info("standby discovery scan incomplete; last-known-good discovered preserved",
			"prefix", storePrefix,
			"phase", phase,
			"cause", cause,
			"candidatesRead", discovered.CandidatesRead,
			"candidatesTotal", discovered.CandidatesTotal)
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionTrue,
			bucketReason:   v1beta1.ReasonListSucceeded,
			bucketMsg:      "",
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   v1beta1.ReasonScanIncomplete,
			sourceMsg:      sourceMsg,
		}, interval, nil, bp)
	}

	// scanBucket may return a MetadataUnreadable error (R-6) embedded in
	// discovered.MetadataErr. Handle that here before stamping conditions.
	if discovered.MetadataErr != nil {
		logger.Error(discovered.MetadataErr, "dump @.json unreadable", "dump", discovered.dumpName())
		r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.EventMetadataParseFailed,
			"failed to parse the metadata (@.json, @.done.json) of dump %q at %q: %v", discovered.dumpName(), discovered.dumpLocation(), discovered.MetadataErr)
		// Log a partial-scan line so operators can correlate.
		logger.Info("partial scan completed",
			"prefix", storePrefix,
			"dumpName", discovered.dumpName(),
			"manifestCount", discovered.manifestCount())
		sourceReason := v1beta1.ReasonMetadataUnreadable
		sourceMsg := fmt.Sprintf("dump %q found at %q but its metadata is unreadable: %v", discovered.dumpName(), discovered.dumpLocation(), discovered.MetadataErr)
		if refusal := discovered.ArchiveRefusal; refusal != nil {
			// The archive refusal names the archive problem and, at a bound
			// destination, the way out: it leads, with the dump's problem
			// after it.
			sourceReason = refusal.reason
			sourceMsg = refusal.message + "; also " + sourceMsg
			if prev := meta.FindStatusCondition(sc.Status.Conditions, v1beta1.StandbyConditionSourceConfigKnown); prev == nil || prev.Reason != refusal.reason {
				r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveRefused, "%s", refusal.message)
			}
		}
		return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
			bucketReadable: metav1.ConditionTrue,
			bucketReason:   v1beta1.ReasonListSucceeded,
			bucketMsg:      "",
			sourceKnown:    metav1.ConditionFalse,
			sourceReason:   sourceReason,
			sourceMsg:      sourceMsg,
		}, interval, nil, bp)
	}

	// ---------------------------------------------------------------
	// Stamp status, set conditions, requeue
	// ---------------------------------------------------------------
	sourceReason := v1beta1.ReasonDumpFound
	sourceMsg := ""
	sourceKnown := metav1.ConditionTrue
	if refusal := discovered.ArchiveRefusal; refusal != nil {
		// The dump is still published; the archive's PITR window is not.
		sourceKnown = metav1.ConditionFalse
		sourceReason = refusal.reason
		sourceMsg = refusal.message
		if prev := meta.FindStatusCondition(sc.Status.Conditions, v1beta1.StandbyConditionSourceConfigKnown); prev == nil || prev.Reason != refusal.reason {
			r.Recorder.Eventf(&sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveRefused, "%s", refusal.message)
		}
	} else if discovered.LatestDump == nil {
		sourceKnown = metav1.ConditionFalse
		sourceReason = v1beta1.ReasonNoDumpFound
		sourceMsg = fmt.Sprintf("no dump found under prefix %q (no @.json objects)", storePrefix)
	} else if discovered.manifestCount() == 0 {
		sourceKnown = metav1.ConditionFalse
		sourceReason = v1beta1.ReasonNoBinlogManifests
		// Not a misconfiguration: the dump was found, but no PITR binlog
		// archive exists yet (dump-only source, or a brand-new source whose
		// first manifest has not been uploaded). Recovery is limited to the
		// dump with no point-in-time window.
		sourceMsg = fmt.Sprintf("dump %q found but no PITR binlog manifests under %q/%s/ yet; "+
			"recovery is limited to the dump (no point-in-time window)",
			discovered.dumpName(), storePrefix, pitrarchive.BinlogSubprefix)
	}

	return r.stampConditionsAndRequeue(ctx, &sc, standbyConditionPair{
		bucketReadable: metav1.ConditionTrue,
		bucketReason:   v1beta1.ReasonListSucceeded,
		bucketMsg:      "",
		sourceKnown:    sourceKnown,
		sourceReason:   sourceReason,
		sourceMsg:      sourceMsg,
	}, interval, discovered, bp)
}

// SetNewStoreFunc overrides the ArchiveStore factory. Used by tests to inject a
// fake store without network access; production code never calls this.
func (r *MysqlStandbyClusterReconciler) SetNewStoreFunc(
	fn func(ctx context.Context, cfg *sidecar.PITRConfig) (sidecar.ArchiveStore, error),
) {
	r.newStoreFunc = fn
}

// SetupWithManager registers the reconciler with the manager.
func (r *MysqlStandbyClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Only a change of the spec (or a deletion), or a binding release
	// request, wakes the reconciler; the discovery loop is driven by
	// RequeueAfter. Its own status writes must not: a failure message that
	// differs on every attempt (an S3 error carries its request ID) is a
	// status change on every attempt, and reacting to it would rescan the
	// bucket as fast as it answers. Key snapshots are not watched: the next
	// scan checks them.
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1beta1.MysqlStandbyCluster{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, standbyReleaseRequested()))).
		Complete(r)
}

// apiReader is the uncached reader (Client when none is set).
func (r *MysqlStandbyClusterReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// ----------------------------------------------------------------------
// Storage backend resolution
// ----------------------------------------------------------------------

// buildStoreCfg converts a MysqlStandbyCluster's source.s3 into a PITRConfig
// (which NewArchiveStore consumes) and returns:
//   - PITRConfig for constructing the store
//   - the logical prefix to scan (the dumps' prefix, beside <prefix>/binlogs)
//   - the archive the standby expects there (destination, encryption and,
//     once bound, the archive's identity)
//   - the path to a temporary credentials directory (empty when not needed)
//   - any configuration error
//
// It reads AWS credentials from the referenced Kubernetes Secret and writes
// them, and the passphrase of read, to a temporary directory that the
// sidecar SDK reads at store construction time. The caller must
// os.RemoveAll the returned dir after the store has been constructed.
func (r *MysqlStandbyClusterReconciler) buildStoreCfg(ctx context.Context, sc *v1beta1.MysqlStandbyCluster, read standbyReadKey) (*sidecar.PITRConfig, string, standbyArchiveExpectation, string, error) {
	s3 := &sc.Spec.Source.S3
	// The archive destination is normalized exactly as the source group's
	// sidecars normalize it (§3.1), so the standby reads the same
	// <prefix>/binlogs the descriptor was created at; the dumps live beside
	// it.
	dest, err := pitrarchive.NewS3Destination(s3.Bucket, s3.Prefix, s3.EndpointURL)
	if err != nil {
		return nil, "", standbyArchiveExpectation{}, "", fmt.Errorf("source.s3: %w", err)
	}
	prefix := path.Dir(dest.KeyPrefix)
	if prefix == "." || prefix == "" {
		// The CRD requires a prefix with at least one segment; this guards
		// an object stored under an older schema from scanning a bucket root.
		return nil, "", standbyArchiveExpectation{}, "", fmt.Errorf("source.s3.prefix %q names no prefix; the standby does not scan a bucket root", s3.Prefix)
	}
	archive := standbyArchiveExpectation{
		dest:       dest,
		encryption: read.encryption,
		archiveID:  read.archiveID,
		sourceUID:  read.sourceUID,
	}
	s3Cfg, credsDir, err := r.buildS3PitrCfg(ctx, sc.Namespace, s3)
	if err != nil {
		return nil, "", archive, credsDir, err
	}
	cfg := &sidecar.PITRConfig{
		StorageType: "S3",
		S3:          s3Cfg,
	}
	if read.configErr != nil {
		return nil, "", archive, credsDir, read.configErr
	}
	// The passphrases never reach the disk: the plaintext store is wrapped
	// with each key in memory (wrap).
	return cfg, prefix, archive, credsDir, nil
}

// standbyArchiveExpectation is what the standby expects of the source
// archive's descriptor: its normalized destination, the encryption of its
// binding (or, before one, the encryption spec.source.decryption implies)
// and, once bound, the bound archive's ID and source UID. Before a binding
// the source group's UID is unknown to the standby, so it reads as a reader
// that expects no particular source.
type standbyArchiveExpectation struct {
	dest       pitrarchive.Destination
	encryption pitrarchive.EncryptionIdentity
	archiveID  string
	sourceUID  types.UID
}

// standbyArchiveRefusal is why the standby refuses the source archive. reason
// is the token without its "PITR" prefix (e.g. ArchiveLegacy), used as the
// SourceConfigKnown reason.
type standbyArchiveRefusal struct {
	reason  string
	message string
}

// standbyArchiveRefusalReasons maps each refusal token the standby's
// read of the source archive can return (the descriptor read, the manifest
// loads and the scan's own identity, reset-epoch and history checks) to its
// SourceConfigKnown reason: the token without its "PITR" prefix. Any other
// token, or none, is ArchiveUnreadable. ArchiveNotFound never reaches it: a
// prefix without an archive is a dump-only source.
var standbyArchiveRefusalReasons = map[pitrarchive.Token]string{
	pitrarchive.TokenArchiveListFailed:         v1beta1.ReasonArchiveListFailed,
	pitrarchive.TokenArchiveLegacy:             string(v1beta1.PITRArchiveRefusalReasonArchiveLegacy),
	pitrarchive.TokenArchiveDescriptorMissing:  string(v1beta1.PITRArchiveRefusalReasonArchiveDescriptorMissing),
	pitrarchive.TokenArchiveVersionUnsupported: string(v1beta1.PITRArchiveRefusalReasonArchiveVersionUnsupported),
	pitrarchive.TokenArchiveObjectInvalid:      v1beta1.ReasonArchiveObjectInvalid,
	pitrarchive.TokenArchiveIdentityMismatch:   v1beta1.ReasonArchiveIdentityMismatch,
	pitrarchive.TokenArchiveEncryptionMismatch: string(v1beta1.PITRArchiveRefusalReasonArchiveEncryptionMismatch),
	pitrarchive.TokenArchiveKeyMismatch:        string(v1beta1.PITRArchiveRefusalReasonArchiveKeyMismatch),
	pitrarchive.TokenArchiveHistoryReset:       v1beta1.ReasonArchiveHistoryReset,
	pitrarchive.TokenArchiveUnsafeHistory:      string(v1beta1.PITRArchiveRefusalReasonArchiveUnsafeHistory),
}

func newStandbyArchiveRefusal(err error) *standbyArchiveRefusal {
	tok, ok := pitrarchive.TokenOf(err)
	if !ok {
		tok, _ = pitrarchive.ParseToken(err.Error())
	}
	reason, ok := standbyArchiveRefusalReasons[tok]
	if !ok {
		reason = v1beta1.ReasonArchiveUnreadable
	}
	return &standbyArchiveRefusal{reason: reason, message: err.Error()}
}

// buildS3PitrCfg resolves S3 credentials from the referenced Kubernetes
// Secret and returns (PITRS3Config, tempCredsDir, error). tempCredsDir is
// non-empty when credentials were written to disk; the caller must remove
// it after the store is constructed.
func (r *MysqlStandbyClusterReconciler) buildS3PitrCfg(ctx context.Context, namespace string, s3 *v1beta1.StandbyS3Source) (*sidecar.PITRS3Config, string, error) {
	cfg := &sidecar.PITRS3Config{
		Bucket:      s3.Bucket,
		Region:      s3.Region,
		EndpointURL: s3.EndpointURL,
	}

	var credsDir string
	if s3.CredentialsSecretName != "" {
		var err error
		credsDir, err = r.resolveS3CredsToDir(ctx, namespace, s3.CredentialsSecretName)
		if err != nil {
			return nil, credsDir, fmt.Errorf("resolve S3 credentials from secret %q: %w", s3.CredentialsSecretName, err)
		}
		cfg.AWSCredsDir = credsDir
	}

	return cfg, credsDir, nil
}

// wrap returns inner reading and writing with passphrase (inner itself
// when passphrase is empty), refusing plaintext objects.
func (r *MysqlStandbyClusterReconciler) wrap(inner sidecar.ArchiveStore, passphrase []byte) sidecar.ArchiveStore {
	if r.wrapStore != nil {
		return r.wrapStore(inner, passphrase)
	}
	if len(passphrase) == 0 {
		return inner
	}
	return sidecar.WrapWithEncryptionOptions(inner, passphrase, false)
}

// resolveS3CredsToDir fetches the named Secret and writes its AWS credential
// keys into a temporary directory in the format sidecar.newS3Store expects
// (one plain-text file per key, matching the backup Job mount layout).
//
// Expected Secret keys:
//   - AWS_ACCESS_KEY_ID (required)
//   - AWS_SECRET_ACCESS_KEY (required)
//   - AWS_SESSION_TOKEN (optional)
//   - AWS_REGION (optional)
//
// Returns the path to the temp dir. The caller must remove it after the
// ArchiveStore has been constructed (the SDK reads the files once, at init).
func (r *MysqlStandbyClusterReconciler) resolveS3CredsToDir(ctx context.Context, namespace, secretName string) (string, error) {
	var secret corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: secretName}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("Secret %q not found", secretName)
		}
		return "", fmt.Errorf("get Secret %q: %w", secretName, err)
	}

	ak := strings.TrimSpace(string(secret.Data["AWS_ACCESS_KEY_ID"]))
	sk := strings.TrimSpace(string(secret.Data["AWS_SECRET_ACCESS_KEY"]))
	if ak == "" || sk == "" {
		return "", fmt.Errorf("Secret %q is missing AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY", secretName)
	}

	st := strings.TrimSpace(string(secret.Data["AWS_SESSION_TOKEN"]))
	rg := strings.TrimSpace(string(secret.Data["AWS_REGION"]))

	dir, err := standbyCreds(ak, sk, st, rg)
	if err != nil {
		return "", fmt.Errorf("create S3 creds tempdir: %w", err)
	}
	return dir, nil
}

// standbyTempDir creates the directory a reconcile stages a bucket's
// credentials and passphrase in. Its error never carries the directory's
// random name: the error becomes a condition message, a message that
// differs on every attempt is a status change on every attempt, and each
// status write wakes the reconciler again at once (the operator ran some
// hundred reconciles a second against a read-only /tmp).
func standbyTempDir() (string, error) {
	dir, err := os.MkdirTemp("", "bloodraven-standby-creds-*")
	if err != nil {
		cause := err
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			cause = pathErr.Err
		}
		return "", fmt.Errorf("no writable temporary directory under %s: %w", os.TempDir(), cause)
	}
	return dir, nil
}

// standbyCreds writes AWS credentials to a temporary directory in the same
// layout that sidecar.newS3Store expects (one file per env-var key). Returns
// the tempdir path. The caller must os.RemoveAll the returned dir when done.
func standbyCreds(accessKey, secretKey, sessionToken, region string) (string, error) {
	dir, err := standbyTempDir()
	if err != nil {
		return "", err
	}
	files := map[string]string{
		"AWS_ACCESS_KEY_ID":     accessKey,
		"AWS_SECRET_ACCESS_KEY": secretKey,
	}
	if sessionToken != "" {
		files["AWS_SESSION_TOKEN"] = sessionToken
	}
	if region != "" {
		files["AWS_REGION"] = region
	}
	for name, val := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(val), 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return "", fmt.Errorf("write %s: %w", name, err)
		}
	}
	return dir, nil
}

// ----------------------------------------------------------------------
// Bucket scanning
// ----------------------------------------------------------------------

// standbyScanResult holds the parsed output of a single bucket scan.
// MetadataErr is non-nil when readDumpAtJSON failed (R-6); in that case
// LatestDump holds only the name and location (we found the directory).
type standbyScanResult struct {
	// LatestDump is the newest dump; nil when the prefix holds none.
	LatestDump *v1beta1.StandbyDump
	// BinlogArchive is the verified source archive identity and its window;
	// nil when there is no archive or it was refused.
	BinlogArchive *v1beta1.StandbyBinlogArchive
	// ArchiveRefusal is set when the source archive was refused. LatestDump
	// is still published; BinlogArchive stays nil.
	ArchiveRefusal *standbyArchiveRefusal
	// Descriptor is the archive's descriptor when it verified with the key
	// the scan read with, also when a manifest refused the archive later:
	// it is the proof that binds the key.
	Descriptor *pitrarchive.Descriptor
	// MetadataErr is set when the chosen dump's @.json could not be parsed.
	// The caller stamps SourceConfigKnown=False / MetadataUnreadable in that case.
	MetadataErr error
	// Incomplete is true when List succeeded but the scan was cut short by a
	// context deadline/cancel during the @.json fan-out or the manifest loop.
	// When set, the dump/manifest fields hold only a PARTIAL view and MUST NOT
	// be published; the caller stamps SourceConfigKnown=False / ScanIncomplete
	// and preserves the previous status.discovered (correctness over freshness).
	// A ctx error during List is surfaced as a returned error instead, not here.
	Incomplete bool
	// IncompletePhase names the sub-phase that was cut short when Incomplete is
	// true ("dump @.json" for the candidate fan-out, "manifest" for the manifest
	// loop). It drives an accurate ScanIncomplete message so on-call triage is
	// not misled about which read phase stalled. Empty when Incomplete is false.
	IncompletePhase string
	// IncompleteCause says why the scan is incomplete when it was not a
	// context deadline/cancel ("" means deadline): a manifest listed but
	// gone when read.
	IncompleteCause string
	// CandidatesRead / CandidatesTotal are operator-correlation counters: how
	// many dump @.json candidates were read versus the total discovered when an
	// incomplete scan was detected during the @.json fan-out. Both zero when
	// Incomplete is false or when the cut-short happened in the manifest phase
	// (where every dump @.json had already been read).
	CandidatesRead  int
	CandidatesTotal int
}

// dumpName is the latest dump's name, or "" when there is none.
func (s *standbyScanResult) dumpName() string {
	if s.LatestDump == nil {
		return ""
	}
	return s.LatestDump.Name
}

// dumpLocation is the newest dump's directory key, "" without one. Its
// namespace directory tells same-name dumps of two namespaces apart.
func (s *standbyScanResult) dumpLocation() string {
	if s.LatestDump == nil {
		return ""
	}
	return s.LatestDump.Location
}

// manifestCount is the verified archive's manifest count, 0 without one.
func (s *standbyScanResult) manifestCount() int32 {
	if s.BinlogArchive == nil {
		return 0
	}
	return s.BinlogArchive.ManifestCount
}

// fileCount is the verified archive's binlog file count, 0 without one.
func (s *standbyScanResult) fileCount() int32 {
	if s.BinlogArchive == nil {
		return 0
	}
	return s.BinlogArchive.FileCount
}

// scanBucket lists the bucket under prefix, finds the newest dump and reads
// binlog manifests. Returns a zero-value standbyScanResult on a clean-but-empty
// bucket (not an error).
//
// Timeout model (WISHLIST #44): scanBucket derives its own two-phase budgets
// from the parent ctx and the discovery interval, because the work size is not
// known until List returns:
//   - List runs under a fixed standbyListTimeout(interval) = min(interval, 30s).
//     A ctx error here is returned to the caller (List did not complete) so it
//     can stamp ScanIncomplete rather than a genuine ListFailed.
//   - The read phase (@.json fan-out + manifest loop) runs under a work-aware
//     standbyReadTimeout computed from the discovered work size and clamped to
//     [30s, interval]. A ctx error here sets result.Incomplete=true; the caller
//     preserves last-known-good status.discovered and stamps ScanIncomplete.
//
// logger and sc are used to emit a Warning event (R-4) when LoadManifest fails
// for a specific manifest key. store reads the archive and lists; dumpStore
// reads the dumps' @.json.
func (r *MysqlStandbyClusterReconciler) scanBucket(
	ctx context.Context,
	logger interface{ Info(string, ...interface{}) },
	sc *v1beta1.MysqlStandbyCluster,
	store sidecar.ArchiveStore,
	dumpStore sidecar.ArchiveStore,
	prefix string,
	archive standbyArchiveExpectation,
	interval time.Duration,
) (*standbyScanResult, error) {
	listPrefix := standbyListPrefix(prefix)

	// --- List phase: fixed timeout (min(interval, 30s)). ---
	listCtx, cancelList := context.WithTimeout(ctx, standbyListTimeout(interval))
	keys, err := store.List(listCtx, listPrefix)
	// Cancel eagerly (not via defer): listCtx is dead once List returns, and an
	// eager cancel keeps a future inserted early-return between here and the read
	// phase from leaking the List context.
	cancelList()
	if err != nil {
		return nil, fmt.Errorf("list prefix %q: %w", listPrefix, err)
	}

	result := &standbyScanResult{}

	// -------------------------------------------------------------------
	// R-1: Find the newest dump directory by timestamp from @.json, not
	// lexicographic order.
	//
	// Layout: <prefix>/ns_<namespace>/<backupName>/@.json, or
	// <prefix>/<backupName>/@.json for a dump written before the namespace
	// directory (backupmeta.ParseDumpDir).
	// Backup names come from GenerateName with random base36 suffixes —
	// they do NOT sort by time. We:
	//   1. Collect all @.json-bearing directories.
	//   2. Read @.json for each candidate and pick the one with the largest
	//      "end" timestamp.
	//   3. Log if the timestamp-newest differs from the lex-newest.
	// -------------------------------------------------------------------
	var dumpDirs []string
	for _, key := range keys {
		if !strings.HasSuffix(key, "/"+standbyAtJSONSuffix) {
			continue
		}
		// dir is "<prefix>/ns_<namespace>/<backupName>" or, legacy,
		// "<prefix>/<backupName>".
		dir := strings.TrimSuffix(key, "/"+standbyAtJSONSuffix)
		rel, ok := standbyRelUnderPrefix(dir, prefix)
		if !ok {
			continue
		}
		// Reject other nesting: a valid backup dir is a dump directory
		// of one of the two layouts.
		if _, _, isDump := backupmeta.ParseDumpDir(rel); isDump {
			dumpDirs = append(dumpDirs, dir)
		}
	}

	// Count manifest keys now so the read-phase budget covers them too (the
	// manifest loop reads one object per manifest key — V5).
	binlogPrefix := archive.dest.KeyPrefix
	manifestPrefix := sidecar.ManifestKeyPrefix(binlogPrefix)
	manifestKeyCount := 0
	for _, key := range keys {
		if strings.HasPrefix(key, manifestPrefix) && strings.HasSuffix(key, ".json") &&
			sidecar.SiteFromManifestKey(key) != "" {
			manifestKeyCount++
		}
	}

	// --- Read phase: work-aware timeout, clamped to [30s, interval]. ---
	workItems := len(dumpDirs) + manifestKeyCount
	readCtx, cancelRead := context.WithTimeout(ctx, standbyReadTimeout(interval, workItems))
	defer cancelRead()

	if len(dumpDirs) > 0 {
		sort.Strings(dumpDirs)
		lexNewest := dumpDirs[len(dumpDirs)-1]

		// Read @.json for every candidate with bounded concurrency. We gather
		// per-dir (meta, err) FIRST, then perform the deterministic newest
		// selection serially below — concurrency must not change the result.
		type candidateResult struct {
			meta *standbyDumpMeta
			err  error
		}
		results := make([]candidateResult, len(dumpDirs))

		g, gctx := errgroup.WithContext(readCtx)
		g.SetLimit(standbyDumpMetaConcurrency)
		for i, dir := range dumpDirs {
			g.Go(func() error {
				atKey := dir + "/" + standbyAtJSONSuffix
				meta, metaErr := r.cachedDumpMeta(gctx, dumpStore, atKey)
				results[i] = candidateResult{meta: meta, err: metaErr}
				return nil
			})
		}
		// All goroutines return nil, so Wait never errors; check it anyway to
		// satisfy errcheck and to be robust if that invariant ever changes.
		if err := g.Wait(); err != nil {
			return nil, fmt.Errorf("dump metadata fan-out: %w", err)
		}

		// Incompleteness check: a ctx error on ANY candidate means the read
		// phase was cut short — do NOT trust the partial selection (correctness
		// over freshness). Count how many candidates we actually read for
		// operator correlation.
		candidatesRead := 0
		for _, cr := range results {
			if cr.err != nil && isContextErr(cr.err) {
				result.Incomplete = true
			} else {
				candidatesRead++
			}
		}
		if result.Incomplete {
			result.IncompletePhase = "dump @.json"
			result.CandidatesRead = candidatesRead
			result.CandidatesTotal = len(dumpDirs)
			// Still prune so the cache stays bounded; pruning only removes
			// entries for dumps no longer present in this (successful) List, so
			// it is safe even on a partial read.
			r.pruneSeenDumpDirs(listPrefix, dumpDirs)
			return result, nil
		}

		// Deterministic newest selection over the sorted dumpDirs. Largest end
		// time wins; the comparison uses strict .After(), so on an EXACT end-time
		// tie the lex-smallest dir (earliest in the sorted slice) is kept (V9).
		// Iterating in sorted order makes this byte-identical to the prior serial
		// implementation for any non-timeout input.
		var bestDir string
		var bestEnd time.Time
		var bestMeta *standbyDumpMeta
		var bestMetaErr error
		for i, dir := range dumpDirs {
			meta, metaErr := results[i].meta, results[i].err
			if metaErr != nil {
				// Non-ctx parse/Get error. Record it for the lex-newest; other
				// candidates may still be readable.
				if dir == lexNewest {
					bestMetaErr = metaErr
					bestDir = dir
					// Continue — a later candidate with a parseable @.json wins.
				}
				continue
			}
			var endTime time.Time
			if meta.DumpCompletionTime != nil {
				endTime = meta.DumpCompletionTime.Time
			}
			if bestDir == "" || endTime.After(bestEnd) {
				bestDir = dir
				bestEnd = endTime
				bestMeta = meta
				bestMetaErr = nil
			}
		}

		// If every candidate failed to parse, fall back to lex-newest with warning.
		if bestDir == "" {
			bestDir = lexNewest
			bestMetaErr = fmt.Errorf("all %d candidates had unreadable @.json", len(dumpDirs))
		}

		result.LatestDump = &v1beta1.StandbyDump{
			Name:     path.Base(bestDir),
			Location: bestDir + "/",
		}

		if bestMetaErr != nil {
			// R-6: propagate parse error so caller can stamp MetadataUnreadable.
			result.MetadataErr = bestMetaErr
		} else if bestMeta != nil {
			// Log if the timestamp-best differs from the lex-newest candidate.
			if bestDir != lexNewest {
				logger.Info("dump selection: timestamp-newest differs from lex-newest",
					"selectedDump", result.LatestDump.Name,
					"selectedLocation", result.LatestDump.Location,
					"lexNewest", path.Base(lexNewest),
					"selectedEndTime", bestEnd)
			}
			result.LatestDump.CompletionTime = bestMeta.DumpCompletionTime
			result.LatestDump.GtidExecuted = bestMeta.DumpGtidExecuted
			if bestMeta.DumpSizeBytes > 0 {
				size := bestMeta.DumpSizeBytes
				result.LatestDump.SizeBytes = &size
			}
		}
	}

	// Prune memoized @.json metadata for dumps that no longer exist under
	// this prefix (e.g. retention removed them), so the cache stays bounded
	// by the live dump set rather than every dump ever observed.
	r.pruneSeenDumpDirs(listPrefix, dumpDirs)

	// -------------------------------------------------------------------
	// Open the source archive (§3.3, reader role): the descriptor must parse
	// and agree with the standby's encryption settings, and its keyCheck
	// must verify. A prefix with no archive at all is a dump-only source.
	// Every refusal publishes the dump without a PITR window.
	// -------------------------------------------------------------------
	desc, openErr := sidecar.OpenArchiveForRead(readCtx, store, binlogPrefix, pitrarchive.Expectation{
		Role:        pitrarchive.RoleReader,
		SourceUID:   archive.sourceUID,
		ArchiveID:   archive.archiveID,
		Destination: archive.dest,
		Encryption:  archive.encryption,
	})
	if openErr != nil {
		if isContextErr(openErr) || readCtx.Err() != nil {
			result.Incomplete = true
			result.IncompletePhase = "manifest"
			return result, nil
		}
		if tok, _ := pitrarchive.TokenOf(openErr); tok == pitrarchive.TokenArchiveNotFound {
			return result, nil
		}
		result.ArchiveRefusal = newStandbyArchiveRefusal(openErr)
		return result, nil
	}
	result.Descriptor = desc

	// -------------------------------------------------------------------
	// Read per-site binlog manifests under <prefix>/binlogs/.
	// Layout: <prefix>/binlogs/manifest-<site>.json
	// sidecar.ManifestKeyPrefix("<prefix>/binlogs") → "<prefix>/binlogs/manifest-"
	// Every manifest must be version 2 and name the descriptor's archive;
	// one that does not refuses the whole archive.
	// -------------------------------------------------------------------
	window := v1beta1.StandbyBinlogArchive{}
	var markedSites []string
	for _, key := range keys {
		if !strings.HasPrefix(key, manifestPrefix) || !strings.HasSuffix(key, ".json") {
			continue
		}

		site := sidecar.SiteFromManifestKey(key)
		if site == "" {
			continue
		}
		m, err := sidecar.LoadManifest(readCtx, store, binlogPrefix, site)
		if err != nil {
			// A ctx error means the read phase was cut short during the manifest
			// loop — the manifest aggregates would be partial (undercounted
			// ManifestCount, wrong newest/oldest binlog times). Flag the whole
			// scan incomplete so the caller preserves last-known-good (V1/V5).
			// The cut-short happened in the MANIFEST phase: every dump @.json was
			// already read, so the dump-candidate counters stay zero — setting
			// them to len(dumpDirs) here would misreport "read N/N dump @.json
			// candidates" for a manifest-phase stall and mislead on-call triage.
			if isContextErr(err) {
				result.Incomplete = true
				result.IncompletePhase = "manifest"
				return result, nil
			}
			// R-4: emit a Warning event so corruption is visible in the event
			// stream. An unreadable manifest also refuses the archive: a
			// window computed without it would overstate what is archived.
			r.Recorder.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventManifestParseFailed,
				"failed to parse binlog manifest %q: %v", key, err)
			// Keep a refusal token first (legacy, newer-version or invalid
			// v2 manifest), so it names the reason rather than
			// ArchiveUnreadable (F043).
			result.ArchiveRefusal = newStandbyArchiveRefusal(wrapTokenFirst("manifest "+key, err))
			return result, nil
		}
		if m.ArchiveID == "" {
			// The loader refuses a stored v2 manifest without an archive
			// ID, so an empty one means the object listed a moment ago is
			// gone (retention, a site's cleanup). That is not a second
			// archive; rescan rather than publish a partial window (F162).
			result.Incomplete = true
			result.IncompletePhase = "manifest"
			result.IncompleteCause = fmt.Sprintf("manifest %s was listed but is gone; rescanning", key)
			return result, nil
		}
		if m.ArchiveID != desc.ArchiveID {
			result.ArchiveRefusal = newStandbyArchiveRefusal(&pitrarchive.VerifyError{
				Token: pitrarchive.TokenArchiveIdentityMismatch, ArchiveID: desc.ArchiveID, Destination: archive.dest.String(),
				Detail:    fmt.Sprintf("manifest %s names archive %q", key, m.ArchiveID),
				Procedure: "the prefix mixes two archives; point the standby at one archive's prefix",
			})
			return result, nil
		}
		if m.Epoch != nil && m.Epoch.ResetReason != "" {
			// D-35: a reset epoch refuses every replay from this archive,
			// as pitr-download does, so no window is advertised (F044).
			result.ArchiveRefusal = newStandbyArchiveRefusal(&pitrarchive.VerifyError{
				Token: pitrarchive.TokenArchiveHistoryReset, ArchiveID: desc.ArchiveID, Destination: archive.dest.String(),
				Detail:    fmt.Sprintf("site %s: %s", site, m.Epoch.ResetReason),
				Procedure: "start a new archive prefix on the source and take a full backup",
			})
			return result, nil
		}
		window.ManifestCount++
		if m.HistoryIntegrity != nil {
			// D-34: a site with a history-integrity marker serves no
			// replay, so its files are not part of the window. When every
			// site is marked nothing is restorable (checked below).
			markedSites = append(markedSites, site)
			continue
		}

		for _, f := range m.Files {
			window.FileCount++
			window.SizeBytes += f.Size
			if !f.FirstEventTime.IsZero() {
				t := metav1.NewTime(f.FirstEventTime)
				if window.OldestEventTime == nil ||
					f.FirstEventTime.Before(window.OldestEventTime.Time) {
					window.OldestEventTime = &t
				}
			}
			if !f.LastEventTime.IsZero() {
				t := metav1.NewTime(f.LastEventTime)
				if window.NewestEventTime == nil ||
					f.LastEventTime.After(window.NewestEventTime.Time) {
					window.NewestEventTime = &t
				}
			}
		}
	}

	if window.ManifestCount > 0 && int32(len(markedSites)) == window.ManifestCount {
		result.ArchiveRefusal = newStandbyArchiveRefusal(&pitrarchive.VerifyError{
			Token: pitrarchive.TokenArchiveUnsafeHistory, ArchiveID: desc.ArchiveID, Destination: archive.dest.String(),
			Detail:    fmt.Sprintf("every site's manifest carries a history-integrity marker (%s)", strings.Join(markedSites, ", ")),
			Procedure: "fix the source's replication or binlog settings, then start a new archive prefix and take a full backup",
		})
		return result, nil
	}
	// The identity and the window are published together or not at all.
	window.Identity = v1beta1.PITRArchiveIdentity{
		ArchiveID:   desc.ArchiveID,
		Destination: archive.dest.String(),
		Source: v1beta1.PITRArchiveSource{
			Namespace: desc.Source.Namespace,
			Name:      desc.Source.Name,
			UID:       desc.Source.UID,
		},
		EncryptionMode: v1beta1.EncryptionMode(desc.Encryption.Mode),
		Algorithm:      v1beta1.EncryptionAlgorithm(desc.Encryption.Algorithm),
	}
	result.BinlogArchive = &window
	return result, nil
}

// pruneSeenDumpDirs prunes the @.json metadata cache to the dump dirs observed
// in the current (successful) List under listPrefix. Pruning is best-effort and
// only removes entries for dumps absent from this List; it never causes a wrong
// selection because an absent dump cannot reappear in a later List (V8).
func (r *MysqlStandbyClusterReconciler) pruneSeenDumpDirs(listPrefix string, dumpDirs []string) {
	seenAtKeys := make(map[string]struct{}, len(dumpDirs))
	for _, dir := range dumpDirs {
		seenAtKeys[dir+"/"+standbyAtJSONSuffix] = struct{}{}
	}
	r.pruneDumpMetaCache(listPrefix, seenAtKeys)
}

// isContextErr reports whether err is (or wraps) a context cancellation or
// deadline. Used to distinguish a scan cut short by a deadline (→ ScanIncomplete,
// preserve last-known-good) from a genuine List/parse failure.
func isContextErr(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// standbyListTimeout bounds the List phase of one discovery scan. It mirrors the
// historical fixed scan budget: min(interval, standbyDefaultScanTimeout).
func standbyListTimeout(interval time.Duration) time.Duration {
	if interval > 0 && interval < standbyDefaultScanTimeout {
		return interval
	}
	return standbyDefaultScanTimeout
}

// standbyReadTimeout bounds the read phase (@.json fan-out + manifest loop) of a
// discovery scan, sized to the work discovered by List. The budget is
// perItem*workItems clamped to [standbyDefaultScanTimeout (floor), interval (cap)]:
// the floor preserves the historical 30s minimum on a tiny bucket; the cap lets a
// large cold start use up to the full discovery interval instead of flapping on a
// fixed 30s. With bounded concurrency the reads finish well within this budget.
func standbyReadTimeout(interval time.Duration, workItems int) time.Duration {
	budget := standbyPerItemScanBudget * time.Duration(workItems)
	if budget < standbyDefaultScanTimeout {
		budget = standbyDefaultScanTimeout
	}
	if interval > 0 && budget > interval {
		budget = interval
	}
	return budget
}

// standbyListPrefix and standbyRelUnderPrefix take the dump prefix already
// normalized by pitrarchive.NewS3Destination (no leading or trailing "/",
// no empty or "." segments), the same spelling the source wrote under.
func standbyListPrefix(prefix string) string {
	if prefix == "" {
		return ""
	}
	return prefix + "/"
}

func standbyRelUnderPrefix(key, prefix string) (string, bool) {
	if prefix == "" {
		return strings.TrimPrefix(key, "/"), true
	}
	boundary := prefix + "/"
	if !strings.HasPrefix(key, boundary) {
		return "", false
	}
	return strings.TrimPrefix(key, boundary), true
}

// mysqlshAtJSON is the raw JSON shape mysqlsh writes to the dump's @.json file.
// Unknown fields are silently ignored; this is a subset of what mysqlsh writes.
type mysqlshAtJSON struct {
	// End is a completion timestamp in RFC3339 format. mysqlsh writes the
	// completion time to @.done.json, not here; a value here is used only
	// when the dump has no readable @.done.json end.
	End string `json:"end"`
	// GtidExecuted is the GTID set captured at dump time.
	GtidExecuted string `json:"gtidExecuted"`
	// TotalBytes is the total size of the dump in bytes.
	TotalBytes int64 `json:"totalBytes"`
	// TotalDataBytes is an alternative size field used in older mysqlsh versions.
	TotalDataBytes int64 `json:"totalDataBytes"`
}

// standbyDumpMeta is the parsed output of readDumpAtJSON.
// Fields are nil/zero when @.json is missing or partially readable.
type standbyDumpMeta struct {
	DumpCompletionTime *metav1.Time
	DumpGtidExecuted   string
	DumpSizeBytes      int64
}

// standbyDoneJSONName is the file mysqlsh writes last, when the dump
// finished; its "end" is the dump's completion time.
const standbyDoneJSONName = "@.done.json"

// mysqlshDoneJSON is the part of @.done.json the standby reads.
type mysqlshDoneJSON struct {
	End string `json:"end"`
}

// parseMysqlshTime parses a mysqlsh timestamp: "YYYY-MM-DD HH:MM:SS[.ffffff]"
// in the dump container's zone, UTC (as dump-meta reads it), or RFC3339.
func parseMysqlshTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{"2006-01-02 15:04:05.999999", time.RFC3339Nano, "2006-01-02T15:04:05.999999"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// readDumpAtJSON fetches and parses the @.json file at key, and the dump's
// @.done.json beside it, from the store. The completion time is
// @.done.json's end: mysqlsh writes it there when the dump finishes, so a
// dump without it (still running, or failed) has no completion time and
// loses the newest-dump selection to every finished one, whatever its
// directory's name or layout.
// A missing @.json returns an empty standbyDumpMeta (not an error).
// A malformed file returns the parse error — the caller must handle it (R-6).
func (r *MysqlStandbyClusterReconciler) readDumpAtJSON(ctx context.Context, store sidecar.ArchiveStore, key string) (*standbyDumpMeta, error) {
	data, ok, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", key, err)
	}
	if !ok {
		return &standbyDumpMeta{}, nil
	}
	var raw mysqlshAtJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		// R-6: propagate the parse error; do not silently return empty metadata.
		return nil, fmt.Errorf("unmarshal %s: %w", key, err)
	}
	out := &standbyDumpMeta{
		DumpGtidExecuted: raw.GtidExecuted,
	}
	if raw.TotalBytes > 0 {
		out.DumpSizeBytes = raw.TotalBytes
	} else if raw.TotalDataBytes > 0 {
		out.DumpSizeBytes = raw.TotalDataBytes
	}
	doneKey := strings.TrimSuffix(key, standbyAtJSONSuffix) + standbyDoneJSONName
	doneData, doneFound, err := store.Get(ctx, doneKey)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", doneKey, err)
	}
	end := raw.End
	if doneFound {
		var done mysqlshDoneJSON
		if err := json.Unmarshal(doneData, &done); err != nil {
			return nil, fmt.Errorf("unmarshal %s: %w", doneKey, err)
		}
		if done.End != "" {
			end = done.End
		}
	}
	if t, ok := parseMysqlshTime(end); ok {
		mt := metav1.NewTime(t)
		out.DumpCompletionTime = &mt
	}
	return out, nil
}

// cachedDumpMeta returns the parsed @.json metadata for key, reading from the
// object store only on a cache miss. Dump directories are immutable once
// written, so a successful parse is memoized for the life of the controller
// and reused across discovery scans — bounding each scan's GETs to the dumps
// that appeared since the previous scan instead of re-reading every historical
// dump every 5 minutes.
//
// Only a successful, non-empty parse is cached. A transient Get failure or a
// malformed @.json (R-6) is returned uncached so it is retried on the next
// scan — and, in the malformed case, keeps stamping
// SourceConfigKnown=False/MetadataUnreadable.
func (r *MysqlStandbyClusterReconciler) cachedDumpMeta(ctx context.Context, store sidecar.ArchiveStore, key string) (*standbyDumpMeta, error) {
	r.dumpMetaMu.Lock()
	if m, ok := r.dumpMetaCache[key]; ok {
		r.dumpMetaMu.Unlock()
		mc := m
		return &mc, nil
	}
	r.dumpMetaMu.Unlock()

	meta, err := r.readDumpAtJSON(ctx, store, key)
	if err != nil {
		return nil, err
	}
	// Only a finished dump is cached: a dump without a completion time may
	// still be running, and its @.done.json is picked up on a later scan.
	// An all-zero result also means the object was missing (a list/delete
	// race) or empty.
	if meta != nil && meta.DumpCompletionTime != nil {
		r.dumpMetaMu.Lock()
		if r.dumpMetaCache == nil {
			r.dumpMetaCache = make(map[string]standbyDumpMeta)
		}
		r.dumpMetaCache[key] = *meta
		r.dumpMetaMu.Unlock()
	}
	return meta, nil
}

// pruneDumpMetaCache drops memoized entries for dumps no longer present under
// scopePrefix. seen holds the @.json keys observed in the current scan. Only
// keys with this scan's dump-directory shape ("<scopePrefix><dir>/@.json",
// dir a backupmeta.ParseDumpDir directory) are eligible, so a standby
// watching a nested prefix never evicts another standby's entries.
func (r *MysqlStandbyClusterReconciler) pruneDumpMetaCache(scopePrefix string, seen map[string]struct{}) {
	if scopePrefix == "" {
		// An empty prefix (bucket root) cannot be scoped against other
		// standbys, so skip pruning. GETs are still bounded by the cache; only
		// growth is unscoped, limited to dumps seen during this controller's
		// uptime. Valid CRs always have a non-empty S3 prefix (enforced by the
		// spec XValidation rule).
		return
	}
	r.dumpMetaMu.Lock()
	defer r.dumpMetaMu.Unlock()
	for k := range r.dumpMetaCache {
		if _, ok := seen[k]; ok {
			continue
		}
		rel := strings.TrimPrefix(k, scopePrefix)
		if rel == k {
			continue // belongs to a different prefix
		}
		dir, isAtJSON := strings.CutSuffix(rel, "/"+standbyAtJSONSuffix)
		if _, _, isDump := backupmeta.ParseDumpDir(dir); isAtJSON && isDump {
			delete(r.dumpMetaCache, k)
		}
	}
}

// ----------------------------------------------------------------------
// Status patching
// ----------------------------------------------------------------------

// standbyConditionPair bundles the two conditions the standby manages.
type standbyConditionPair struct {
	bucketReadable metav1.ConditionStatus
	bucketReason   string
	bucketMsg      string
	sourceKnown    metav1.ConditionStatus
	sourceReason   string
	sourceMsg      string
}

// standbyReadyCondition summarises cp and binding (PITRArchiveBindingReady,
// nil when absent): True/SourceDiscovered when the bucket is readable, the
// source is known and the binding is True or absent, otherwise the status,
// reason and message of the first of BucketReadable, SourceConfigKnown and
// PITRArchiveBindingReady that is not True.
func standbyReadyCondition(cp standbyConditionPair, binding *metav1.Condition, generation int64, now metav1.Time) metav1.Condition {
	c := metav1.Condition{
		Type:               v1beta1.ConditionReady,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		LastTransitionTime: now,
		Reason:             v1beta1.ReasonSourceDiscovered,
		Message:            "the source bucket is readable and its dump and PITR archive are known",
	}
	switch {
	case cp.bucketReadable != metav1.ConditionTrue:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, cp.bucketReason, cp.bucketMsg
	case cp.sourceKnown != metav1.ConditionTrue:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, cp.sourceReason, cp.sourceMsg
	case binding != nil && binding.Status != metav1.ConditionTrue:
		c.Status, c.Reason, c.Message = binding.Status, binding.Reason, binding.Message
	}
	return c
}

// stampConditionsAndRequeue applies the conditions and discovered status to the
// CR, then returns a ctrl.Result that requeues after interval.
//
// Idempotency: setCondition preserves LastTransitionTime when status is
// unchanged, so this call is safe to repeat with the same inputs.
func (r *MysqlStandbyClusterReconciler) stampConditionsAndRequeue(
	ctx context.Context,
	sc *v1beta1.MysqlStandbyCluster,
	cp standbyConditionPair,
	interval time.Duration,
	discovered *standbyScanResult,
	bp *standbyBindingPass,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	now := metav1.Now()
	base := sc.DeepCopy()
	// Every write carries the resourceVersion it was computed from: a
	// cached copy that lags a release or an earlier binding write, or a
	// standby deleted and re-created under the same name, must not be
	// overwritten (see the conflict handling below).
	patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})

	// The archive bindings and their condition.
	beforeBinding := meta.FindStatusCondition(sc.Status.Conditions, v1beta1.ConditionPITRArchiveBindingReady).DeepCopy()
	var bindingCond *metav1.Condition
	if bp != nil {
		if bindingCond = bp.condition(); bindingCond != nil {
			bindingCond.LastTransitionTime = now
			setCondition(&sc.Status.Conditions, *bindingCond)
		} else {
			meta.RemoveStatusCondition(&sc.Status.Conditions, v1beta1.ConditionPITRArchiveBindingReady)
		}
		entries := bp.sortedEntries()
		if !pitrBindingsEqual(sc.Status.PITRArchiveBindings, entries) {
			sc.Status.PITRArchiveBindings = entries
		}
	} else {
		bindingCond = beforeBinding
	}

	// R-2: when stamping BucketReadable=False, preserve Status.Discovered
	// (do not nil it). The condition Message already carries the staleness
	// context from the caller. No special action needed here — we only
	// update Status.Discovered when discovered != nil.

	setCondition(&sc.Status.Conditions, metav1.Condition{
		Type:               v1beta1.StandbyConditionBucketReadable,
		Status:             cp.bucketReadable,
		ObservedGeneration: sc.Generation,
		LastTransitionTime: now,
		Reason:             cp.bucketReason,
		Message:            cp.bucketMsg,
	})
	setCondition(&sc.Status.Conditions, metav1.Condition{
		Type:               v1beta1.StandbyConditionSourceConfigKnown,
		Status:             cp.sourceKnown,
		ObservedGeneration: sc.Generation,
		LastTransitionTime: now,
		Reason:             cp.sourceReason,
		Message:            cp.sourceMsg,
	})
	setCondition(&sc.Status.Conditions, standbyReadyCondition(cp, bindingCond, sc.Generation, now))
	sc.Status.ObservedGeneration = sc.Generation

	scanned := false
	if discovered != nil {
		// R-5: LastScanTime is the wall-clock time of the most recent
		// successful bucket scan. BucketScanned events remain suppressed
		// unless substantive discovered content changes.
		//
		// Algorithm:
		//   1. Build newDiscovered WITHOUT LastScanTime.
		//   2. Build a copy of the existing Discovered WITHOUT its LastScanTime.
		//   3. Deep-equal compare the two copies.
		//   4. Always set LastScanTime = now and replace sc.Status.Discovered.
		//   5. Only if they differ: emit the BucketScanned event.
		newDiscovered := &v1beta1.StandbyDiscovered{
			LatestDump:    discovered.LatestDump,
			BinlogArchive: discovered.BinlogArchive,
			// LastScanTime intentionally left nil for comparison purposes.
		}

		// Determine whether the substantive fields changed.
		changed := true
		if sc.Status.Discovered != nil {
			prevNoScan := sc.Status.Discovered.DeepCopy()
			prevNoScan.LastScanTime = nil
			changed = !equality.Semantic.DeepEqual(prevNoScan, newDiscovered)
		}

		newDiscovered.LastScanTime = &now
		sc.Status.Discovered = newDiscovered
		scanned = changed
	}

	err := r.Status().Patch(ctx, sc, patch)
	if apierrors.IsConflict(err) {
		// The cached copy this pass started from was stale (usually by this
		// reconciler's own previous write). When the stored object is the
		// same standby at the same generation and its bindings are the ones
		// this pass started from, nothing this pass decided on moved: write
		// its status over the fresh object. Otherwise write nothing; the
		// next pass starts from the stored state, and recovery rebuilds a
		// binding whose snapshot this pass created.
		var fresh v1beta1.MysqlStandbyCluster
		if gerr := r.apiReader().Get(ctx, client.ObjectKeyFromObject(sc), &fresh); gerr != nil ||
			fresh.UID != base.UID || fresh.Generation != base.Generation ||
			!pitrBindingsEqual(fresh.Status.PITRArchiveBindings, base.Status.PITRArchiveBindings) {
			return ctrl.Result{RequeueAfter: standbyBindingConflictRequeue}, nil
		}
		keepConditionTransitionTimes(fresh.Status.Conditions, sc.Status.Conditions)
		fresh.Status = *sc.Status.DeepCopy()
		if err = r.Status().Update(ctx, &fresh); apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: standbyBindingConflictRequeue}, nil
		}
	}
	if err != nil {
		logger.Error(err, "failed to patch standby status")
		return ctrl.Result{RequeueAfter: interval}, fmt.Errorf("patch status: %w", err)
	}
	if scanned {
		// R-5 (BucketScanned event): emitted only on a state transition
		// (the dump, the archive identity or its window changed), once
		// the status that records it is written.
		r.Recorder.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventBucketScanned,
			"scanned prefix: dump=%q location=%q manifests=%d binlogs=%d",
			discovered.dumpName(), discovered.dumpLocation(), discovered.manifestCount(), discovered.fileCount())
	}
	if bp != nil {
		bp.emit(ctx, beforeBinding, bindingCond)
	}
	return ctrl.Result{RequeueAfter: interval}, nil
}
