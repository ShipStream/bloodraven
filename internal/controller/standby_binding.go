package controller

// The standby's PITR archive read binding (#267). A MysqlStandbyCluster
// binds each source archive it reads to the encryption identity the first
// scan that verified the archive's descriptor accepted, as a group binds the
// archives it reads (#203): the passphrase is copied into an immutable,
// ownerless key snapshot Secret with an acceptance annotation, and every
// later scan reads the archive with the snapshot. An edit of
// spec.source.decryption, or of the Secret it names, is reported on
// PITRArchiveBindingReady (and so on Ready) and never changes what the
// standby reads the archive with. Unlike a group's, a standby's binding is
// proven by the scan itself (no check Job: the operator reads the bucket),
// its entries are only ever Bound, and a release only unbinds: the snapshot
// is kept, labelled released, because it may be the DR cluster's only copy
// of the key. Deleting it is a separate, explicit act.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/actionvalue"
	"github.com/shipstream/bloodraven/internal/backupcrypto"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

const (
	// standbyKeySnapshotNameDomain prefixes the standby snapshot name hash.
	standbyKeySnapshotNameDomain = "bloodraven-standby-pitr-key-v1\x00"
	// standbyBindingConflictRequeue is the requeue after a release or a
	// binding status write lost a race with another writer.
	standbyBindingConflictRequeue = time.Second

	// logMsgStandbyBindingChanged: INFO {standby, bindingID, destination,
	// archiveID, state, reason, keySecretName, cause}.
	logMsgStandbyBindingChanged = "standby pitr archive binding changed"
	// logMsgStandbyBindingReleased: INFO {standby, bindingID, destination,
	// keptSnapshots}.
	logMsgStandbyBindingReleased = "standby pitr archive binding released"

	// standbyBindingCauseScan: a scan verified the archive's descriptor
	// with the key (the standby's proof).
	standbyBindingCauseScan = "scan"
)

// standbyKeySnapshotName is the key snapshot of the standby's binding of one
// archive incarnation at destination: msc-<standby>-pitr-key-<h10>, where
// h10 is the first 10 hex digits of SHA-256(domain ‖ standby uid ‖ "\0" ‖
// destination ‖ "\0" ‖ archiveID ‖ "\0" ‖ descriptor createdAt). The archive
// ID is derived from the source group and the destination only, so a group
// that re-creates its archive at the same prefix reuses it; createdAt tells
// the incarnations apart. An incarnation has exactly one key, and a standby
// snapshots only a key its scan already verified, so the name needs no key
// material: it reveals nothing about the passphrase. The uid keeps a
// re-created standby of the same name off its predecessor's snapshots. A
// standby name longer than about 39 characters is truncated with a hash
// suffix (truncateDNS1123): find snapshots by the binding's keySecretName or
// the standby-cluster-uid label, not by the name pattern.
func standbyKeySnapshotName(sc *v1beta1.MysqlStandbyCluster, destination, archiveID string, createdAt time.Time) string {
	h := sha256.New()
	h.Write([]byte(standbyKeySnapshotNameDomain))
	h.Write([]byte(sc.UID))
	h.Write([]byte{0})
	h.Write([]byte(destination))
	h.Write([]byte{0})
	h.Write([]byte(archiveID))
	h.Write([]byte{0})
	h.Write([]byte(createdAt.UTC().Format(time.RFC3339Nano)))
	return truncateDNS1123("msc-" + sc.Name + "-pitr-key-" + hex.EncodeToString(h.Sum(nil))[:10])
}

// standbyKeySnapshotLabels are a standby key snapshot's labels. The
// standby's name is not a label: it may be longer than a label value.
func standbyKeySnapshotLabels(sc *v1beta1.MysqlStandbyCluster, destination string) map[string]string {
	return map[string]string{
		labelAppName:                   appNamePITRKeySnapshot,
		labelManagedBy:                 managerName,
		v1beta1.StandbyClusterUIDLabel: string(sc.UID),
		v1beta1.PITRBindingIDLabel:     pitrBindingIDFromString(destination),
	}
}

// standbySnapshotReleased reports whether a release marked s.
func standbySnapshotReleased(s *corev1.Secret) bool {
	return s.Labels[v1beta1.PITRBindingReleasedLabel] == "true"
}

// standbySnapshotIntegrityProblem explains why s does not hold entry's
// accepted key, or "". It does not look at the released label: adoption
// accepts a released snapshot, integrity does not.
func standbySnapshotIntegrityProblem(sc *v1beta1.MysqlStandbyCluster, entry *v1beta1.PITRArchiveBinding, s *corev1.Secret) string {
	if s.Labels[v1beta1.StandbyClusterUIDLabel] != string(sc.UID) {
		return fmt.Sprintf("Secret %s does not carry this standby's UID label", s.Name)
	}
	if s.Annotations[v1beta1.PITRDestinationAnnotation] != entry.Destination {
		return fmt.Sprintf("Secret %s is not a snapshot for %s", s.Name, entry.Destination)
	}
	a, err := verifyPITRAcceptance(s)
	if err != nil {
		return fmt.Sprintf("Secret %s does not hold the accepted key: %v", s.Name, err)
	}
	if a.Destination != entry.Destination || a.ArchiveID != entry.ArchiveID || entry.Source == nil || a.Source != *entry.Source ||
		a.Mode != entry.Encryption.Mode || a.Algorithm != entry.Encryption.Algorithm {
		return fmt.Sprintf("Secret %s records the acceptance of another archive (%s)", s.Name, a.ArchiveID)
	}
	return ""
}

// standbyLiveKey is spec.source.decryption's passphrase as the user's
// Secret holds it.
type standbyLiveKey struct {
	// set: spec.source.decryption names a Secret.
	set         bool
	secret, key string
	// trimmed is backupcrypto.TrimPassphrase of the value; nil when
	// missing is set.
	trimmed []byte
	// missing explains why there is no key ("" when there is one).
	missing string
}

// readStandbyLiveKey reads spec.source.decryption's passphrase (cached). A
// missing Secret, key or an all-whitespace value is reported in missing,
// not as an error.
func (r *MysqlStandbyClusterReconciler) readStandbyLiveKey(ctx context.Context, sc *v1beta1.MysqlStandbyCluster) (standbyLiveKey, error) {
	d := sc.Spec.Source.Decryption
	if d == nil || d.PassphraseSecretKeyRef.Name == "" {
		return standbyLiveKey{}, nil
	}
	ref := d.PassphraseSecretKeyRef
	out := standbyLiveKey{set: true, secret: ref.Name, key: ref.PassphraseSecretKeyOrDefault()}
	var s corev1.Secret
	err := r.Get(ctx, types.NamespacedName{Namespace: sc.Namespace, Name: ref.Name}, &s)
	switch {
	case apierrors.IsNotFound(err):
		out.missing = fmt.Sprintf("Secret %q not found", ref.Name)
		return out, nil
	case err != nil:
		return out, fmt.Errorf("get Secret %q: %w", ref.Name, err)
	}
	// The one trim rule (D-7): the archive's keyCheck was computed over
	// these bytes, so strings.TrimSpace (which also strips \v \f U+0085
	// U+00A0) would turn a valid key into a KeyMismatch.
	trimmed := backupcrypto.TrimPassphrase(s.Data[out.key])
	if len(trimmed) == 0 {
		out.missing = fmt.Sprintf("Secret %q key %q is missing or empty", ref.Name, out.key)
		return out, nil
	}
	out.trimmed = append([]byte(nil), trimmed...)
	return out, nil
}

// standbyReadKey is what one scan reads the source with.
type standbyReadKey struct {
	// passphrase is the archive key (trimmed); nil for None.
	passphrase []byte
	// dumpKeys are the keys a dump's @.json is tried with, in order:
	// spec.source.decryption first (a dump key may differ from the archive
	// key, and that is the Secret a restore reads), then the binding's
	// snapshot. Empty reads plaintext.
	dumpKeys [][]byte
	// encryption is the identity the scan expects of the descriptor.
	encryption pitrarchive.EncryptionIdentity
	// archiveID and sourceUID are the bound archive's ("" before a
	// binding): a scan refuses another archive at the destination.
	archiveID string
	sourceUID types.UID
	// configErr: there is no key to read the archive with (no binding and
	// spec.source.decryption's Secret or key is missing, or a bound key
	// snapshot is unusable and the Secret has none either):
	// BucketReadable=False/ConfigError.
	configErr error
}

// standbyKeyFallbackStore reads an object with each store's key in turn and
// returns the first that reads; every other call goes to the first store.
// It serves the dumps' @.json, which may be encrypted with another key than
// the archive.
type standbyKeyFallbackStore struct {
	sidecar.ArchiveStore
	others []sidecar.ArchiveStore
}

func (s standbyKeyFallbackStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	data, ok, err := s.ArchiveStore.Get(ctx, key)
	if err == nil || isContextErr(err) {
		return data, ok, err
	}
	for _, o := range s.others {
		if d, ok2, err2 := o.Get(ctx, key); err2 == nil {
			return d, ok2, nil
		}
	}
	return data, ok, err
}

// standbyBindingPass is one reconcile's work on a standby's bindings: it
// recovers and checks them before the scan (newStandbyBindingPass), picks
// the keys the scan reads with, takes the binding of the current destination
// from the scan's verdict (observe), and computes PITRArchiveBindingReady
// (condition).
type standbyBindingPass struct {
	r   *MysqlStandbyClusterReconciler
	sc  *v1beta1.MysqlStandbyCluster
	now time.Time

	// dest is spec.source.s3's archive destination; destOK is false when it
	// does not resolve (the scan then reports ConfigError).
	dest   pitrarchive.Destination
	destOK bool

	// base is the stored list; entries is the pass's.
	base    []v1beta1.PITRArchiveBinding
	entries []v1beta1.PITRArchiveBinding
	causes  map[string]string

	byName map[string]*corev1.Secret
	live   standbyLiveKey
	read   standbyReadKey

	// lost is the current entry's integrity finding when its snapshot is
	// unusable (pitrIntegrityNotFound or pitrIntegrityInvalid); lostWhy
	// explains it.
	lost    pitrIntegrity
	lostWhy string

	limit            bool
	overflow         []string
	nameHeld         string
	createErr        string
	readopted        string
	notes            []pitrSnapshotNote
	keySourceRemoved string
}

// current is the entry of the current destination, or nil.
func (p *standbyBindingPass) current() *v1beta1.PITRArchiveBinding {
	if !p.destOK {
		return nil
	}
	return findBindingIn(p.entries, pitrBindingID(p.dest))
}

func (p *standbyBindingPass) setState(e *v1beta1.PITRArchiveBinding, reason v1beta1.PITRArchiveBindingReason, message, cause string) {
	message = truncatePITRMessage(message)
	if e.State == v1beta1.PITRArchiveBindingBound && e.Reason == reason && e.Message == message {
		return
	}
	if e.State != v1beta1.PITRArchiveBindingBound || e.Reason != reason {
		e.LastTransitionTime = &metav1.Time{Time: p.now}
	}
	e.State, e.Reason, e.Message = v1beta1.PITRArchiveBindingBound, reason, message
	p.causes[e.ID] = cause
}

// standbyDestination is the archive destination of sc's spec.source.s3,
// or false when it does not resolve (buildStoreCfg reports why).
func standbyDestination(sc *v1beta1.MysqlStandbyCluster) (pitrarchive.Destination, bool) {
	s3 := &sc.Spec.Source.S3
	d, err := pitrarchive.NewS3Destination(s3.Bucket, s3.Prefix, s3.EndpointURL)
	if err != nil {
		return pitrarchive.Destination{}, false
	}
	// buildStoreCfg refuses a bucket root the same way.
	if dir := path.Dir(d.KeyPrefix); dir == "." || dir == "" {
		return pitrarchive.Destination{}, false
	}
	return d, true
}

// newStandbyBindingPass prepares the pass: recovery of entries whose
// accepted snapshot survived a status loss, the integrity of every encrypted
// entry's snapshot, and the keys the scan reads with.
func (r *MysqlStandbyClusterReconciler) newStandbyBindingPass(ctx context.Context, sc *v1beta1.MysqlStandbyCluster) (*standbyBindingPass, error) {
	p := &standbyBindingPass{r: r, sc: sc, now: time.Now(), causes: map[string]string{}, byName: map[string]*corev1.Secret{}}
	p.dest, p.destOK = standbyDestination(sc)
	p.base = make([]v1beta1.PITRArchiveBinding, 0, len(sc.Status.PITRArchiveBindings))
	for i := range sc.Status.PITRArchiveBindings {
		p.base = append(p.base, *sc.Status.PITRArchiveBindings[i].DeepCopy())
	}
	p.entries = make([]v1beta1.PITRArchiveBinding, 0, len(p.base))
	for i := range p.base {
		p.entries = append(p.entries, *p.base[i].DeepCopy())
	}

	var list corev1.SecretList
	if err := r.List(ctx, &list, client.InNamespace(sc.Namespace), client.MatchingLabels{
		labelAppName: appNamePITRKeySnapshot, v1beta1.StandbyClusterUIDLabel: string(sc.UID),
	}); err != nil {
		return nil, fmt.Errorf("list standby key snapshots: %w", err)
	}
	var active []corev1.Secret
	for i := range list.Items {
		s := &list.Items[i]
		p.byName[s.Name] = s
		if standbySnapshotReleased(s) {
			continue
		}
		active = append(active, *s)
		if _, ok := s.Annotations[v1beta1.PITRAcceptedAnnotation]; !ok {
			// A standby creates every snapshot with its acceptance, so a
			// missing one was removed by hand.
			p.notes = append(p.notes, pitrSnapshotNote{secret: s.Name, detail: "it has no acceptance annotation"})
		}
	}

	// Recovery: an accepted, unreleased snapshot rebuilds the Bound entry
	// of a destination that has none (after a status loss, or a crash
	// between the snapshot's creation and the status write).
	inUse := map[string]bool{}
	if p.destOK {
		inUse[p.dest.String()] = true
	}
	var rebuilt []string
	var unreadable []pitrSnapshotNote
	p.entries, rebuilt, p.overflow, unreadable = recoverPITRBindingsScoped(v1beta1.StandbyClusterUIDLabel, string(sc.UID), p.entries, active, inUse, nil, p.now)
	p.notes = append(p.notes, unreadable...)
	if err := p.confirmRecovered(ctx, rebuilt); err != nil {
		return nil, err
	}

	if err := p.checkIntegrity(ctx); err != nil {
		return nil, err
	}
	named := map[string]bool{}
	for _, e := range p.entries {
		named[e.Encryption.KeySecretName] = true
	}
	notes := p.notes[:0]
	for _, n := range p.notes {
		if !named[n.secret] {
			notes = append(notes, n)
		}
	}
	p.notes = notes

	live, err := r.readStandbyLiveKey(ctx, sc)
	if err != nil {
		if p.current() != nil {
			// A bound standby does not need the Secret to read the
			// archive, but the drift it reports cannot be judged: retry
			// rather than write a condition computed without it.
			return nil, err
		}
		live.missing = err.Error()
	}
	p.live = live
	p.selectReadKey()
	return p, nil
}

// confirmRecovered re-reads (uncached) the snapshot of every entry recovery
// rebuilt from the cached listing and drops the rebuild when the snapshot is
// gone, terminating, released or no longer verifies, so a lagging cache
// never resurrects a binding a release just removed.
func (p *standbyBindingPass) confirmRecovered(ctx context.Context, rebuilt []string) error {
	for _, id := range rebuilt {
		e := findBindingIn(p.entries, id)
		if e == nil {
			continue
		}
		var s corev1.Secret
		err := p.r.apiReader().Get(ctx, types.NamespacedName{Namespace: p.sc.Namespace, Name: e.Encryption.KeySecretName}, &s)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("confirm recovered standby key snapshot %s: %w", e.Encryption.KeySecretName, err)
		}
		if err == nil && s.DeletionTimestamp == nil && !standbySnapshotReleased(&s) && standbySnapshotIntegrityProblem(p.sc, e, &s) == "" {
			p.causes[id] = pitrBindingCauseRecovery
			p.byName[s.Name] = &s
			continue
		}
		if prev := findBindingIn(p.base, id); prev != nil {
			*e = *prev.DeepCopy()
			continue
		}
		kept := p.entries[:0]
		for _, x := range p.entries {
			if x.ID != id {
				kept = append(kept, x)
			}
		}
		p.entries = kept
	}
	return nil
}

// checkIntegrity checks the snapshot of every Passphrase entry. A failing
// or missing cached copy is confirmed through the uncached reader, so a
// lagging cache never raises KeyMaterialLost. Nothing is ever deleted or
// re-created: nothing a standby stores can prove that another key is the
// accepted one, so the way back is restoring the snapshot or a release.
func (p *standbyBindingPass) checkIntegrity(ctx context.Context) error {
	for i := range p.entries {
		e := &p.entries[i]
		if e.Encryption.Mode != v1beta1.EncryptionModePassphrase {
			continue
		}
		res, why := pitrIntegrityOK, ""
		problem := func(s *corev1.Secret) string {
			if standbySnapshotReleased(s) {
				return fmt.Sprintf("Secret %s is labelled %s=true", s.Name, v1beta1.PITRBindingReleasedLabel)
			}
			return standbySnapshotIntegrityProblem(p.sc, e, s)
		}
		if cached := p.byName[e.Encryption.KeySecretName]; cached == nil || problem(cached) != "" {
			var s corev1.Secret
			err := p.r.apiReader().Get(ctx, types.NamespacedName{Namespace: p.sc.Namespace, Name: e.Encryption.KeySecretName}, &s)
			switch {
			case apierrors.IsNotFound(err):
				res, why = pitrIntegrityNotFound, fmt.Sprintf("key snapshot Secret %s is missing", e.Encryption.KeySecretName)
			case err != nil:
				return fmt.Errorf("get standby key snapshot %s: %w", e.Encryption.KeySecretName, err)
			default:
				if why = problem(&s); why != "" {
					res = pitrIntegrityInvalid
				} else {
					p.byName[s.Name] = &s
				}
			}
		}
		if p.destOK && e.ID == pitrBindingID(p.dest) {
			p.lost, p.lostWhy = res, why
		}
		switch {
		case res == pitrIntegrityOK && e.Reason == v1beta1.PITRArchiveBindingReasonKeyMaterialLost:
			p.setState(e, v1beta1.PITRArchiveBindingReasonBound, "", pitrBindingCauseIntegrity)
		case res != pitrIntegrityOK:
			cause := pitrBindingCauseIntegrity
			if res == pitrIntegrityNotFound {
				cause = pitrBindingCauseC3
			}
			p.setState(e, v1beta1.PITRArchiveBindingReasonKeyMaterialLost, p.keyMaterialLostMessage(e, res, why, false), cause)
		}
	}
	return nil
}

// keyMaterialLostMessage explains a lost key and the way back. liveOpens:
// spec.source.decryption opened the bound archive in this scan.
func (p *standbyBindingPass) keyMaterialLostMessage(e *v1beta1.PITRArchiveBinding, res pitrIntegrity, why string, liveOpens bool) string {
	var msg string
	if res == pitrIntegrityNotFound {
		msg = fmt.Sprintf("%s; it held the accepted key of archive %s: restore it from a backup of it; the standby does not re-create it by itself, because nothing it stores proves another key is the accepted one",
			why, e.ArchiveID)
	} else {
		msg = fmt.Sprintf("%s; it no longer passes the check of the accepted key of archive %s: do not delete it, it may hold the only copy of that key in this cluster; restore its labels and annotations, or its bytes, from a backup of it",
			why, e.ArchiveID)
	}
	if liveOpens {
		msg += fmt.Sprintf("; spec.source.decryption opens the archive, so the standby reads with it meanwhile; to accept it as the archive's key, release the binding (%s): a release keeps the existing snapshot, and the next scan snapshots spec.source.decryption", p.releaseCommand(e.ID))
	}
	return msg
}

// releaseCommand is the release annotation for binding id.
func (p *standbyBindingPass) releaseCommand(id string) string {
	return v1beta1.ReleasePITRArchiveBindingAnnotation + "=" + actionvalue.Format(id, actionvalue.ConfirmPairs(p.sc.Name, string(p.sc.UID))...)
}

// selectReadKey picks what the scan reads with. A Bound entry of the
// current destination is read with its own identity: its snapshot, or None.
// When its snapshot is unusable the archive is read with
// spec.source.decryption, which gives discovery but never the binding back.
// Without a binding the scan reads with spec.source.decryption, as it
// always did. Dumps are read with spec.source.decryption first, then the
// snapshot.
func (p *standbyBindingPass) selectReadKey() {
	var dumpKeys [][]byte
	if len(p.live.trimmed) > 0 {
		dumpKeys = append(dumpKeys, p.live.trimmed)
	}
	e := p.current()
	if e == nil {
		if !p.live.set {
			p.read = standbyReadKey{encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionNone}}
			return
		}
		p.read = standbyReadKey{
			encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionPassphrase, Algorithm: pitrarchive.AlgorithmAES256GCM},
			passphrase: p.live.trimmed, dumpKeys: dumpKeys,
		}
		if p.live.missing != "" {
			p.read.configErr = errors.New(p.live.missing)
		}
		return
	}
	p.read = standbyReadKey{
		encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionMode(e.Encryption.Mode), Algorithm: string(e.Encryption.Algorithm)},
		archiveID:  e.ArchiveID,
		dumpKeys:   dumpKeys,
	}
	if e.Source != nil {
		p.read.sourceUID = e.Source.UID
	}
	if e.Encryption.Mode != v1beta1.EncryptionModePassphrase {
		return
	}
	if p.lost == pitrIntegrityOK {
		if s := p.byName[e.Encryption.KeySecretName]; s != nil {
			key := append([]byte(nil), s.Data[pitrKeySnapshotDataKey]...)
			p.read.passphrase = key
			if !bytes.Equal(key, p.live.trimmed) {
				p.read.dumpKeys = append(p.read.dumpKeys, key)
			}
			return
		}
	}
	p.read.passphrase = p.live.trimmed
	if len(p.read.passphrase) == 0 {
		why := p.live.missing
		if !p.live.set {
			why = "spec.source.decryption is not set"
		}
		p.read.configErr = fmt.Errorf("binding %s cannot be read: %s, and %s", e.ID, p.lostWhy, why)
	}
}

// observe applies a scan's verdict to the current destination's binding: a
// verified descriptor binds a destination that has none (snapshot first,
// with its acceptance, then the status write). A refusal of the archive
// file itself at a bound destination gets the release hint.
func (p *standbyBindingPass) observe(ctx context.Context, result *standbyScanResult) error {
	if !p.destOK || result == nil {
		return nil
	}
	e := p.current()
	if refusal := result.ArchiveRefusal; refusal != nil && e != nil && result.Descriptor == nil {
		switch refusal.reason {
		case v1beta1.ReasonArchiveIdentityMismatch, string(v1beta1.PITRArchiveRefusalReasonArchiveKeyMismatch),
			string(v1beta1.PITRArchiveRefusalReasonArchiveEncryptionMismatch):
			refusal.message = fmt.Sprintf("%s; binding %s accepted archive %s (%s) at this destination: if the source re-created its archive there, release the binding (%s); a release keeps the key snapshot, and the next scan binds the new archive with spec.source.decryption",
				refusal.message, e.ID, e.ArchiveID, pitrCandidateLabel(e.Encryption), p.releaseCommand(e.ID))
		}
	}
	desc := result.Descriptor
	if desc == nil {
		return nil
	}
	if e != nil {
		if e.Encryption.Mode == v1beta1.EncryptionModePassphrase && p.lost != pitrIntegrityOK {
			p.setState(e, v1beta1.PITRArchiveBindingReasonKeyMaterialLost, p.keyMaterialLostMessage(e, p.lost, p.lostWhy, true), pitrBindingCauseIntegrity)
		}
		return nil
	}
	if len(p.entries) >= pitrArchiveBindingsMax {
		p.limit = true
		return nil
	}
	// A snapshot this standby accepted for the destination may exist that
	// the cached listing missed (a status write that lost a race after the
	// snapshot was created): rebuild from it instead of binding anew.
	if found, err := p.recoverUncached(ctx); err != nil || found {
		return err
	}
	src := v1beta1.PITRArchiveSource{Namespace: desc.Source.Namespace, Name: desc.Source.Name, UID: desc.Source.UID}
	ne := v1beta1.PITRArchiveBinding{
		ID: pitrBindingID(p.dest), Destination: p.dest.String(), ArchiveID: desc.ArchiveID, Source: &src,
		Encryption: v1beta1.PITRArchiveBindingEncryption{
			Mode: v1beta1.EncryptionMode(desc.Encryption.Mode), Algorithm: v1beta1.EncryptionAlgorithm(desc.Encryption.Algorithm),
		},
		State: v1beta1.PITRArchiveBindingBound, Reason: v1beta1.PITRArchiveBindingReasonBound,
		LastTransitionTime: &metav1.Time{Time: p.now},
	}
	if ne.Encryption.Mode == v1beta1.EncryptionModePassphrase {
		ne.Encryption.KeySecretName = standbyKeySnapshotName(p.sc, ne.Destination, ne.ArchiveID, desc.CreatedAt)
		ok, err := p.createSnapshot(ctx, &ne, p.read.passphrase)
		if err != nil || !ok {
			return err
		}
	}
	p.entries = append(p.entries, ne)
	p.causes[ne.ID] = standbyBindingCauseScan
	return nil
}

// recoverUncached rebuilds the current destination's entry from an
// accepted, unreleased snapshot read uncached, and reports whether it did.
func (p *standbyBindingPass) recoverUncached(ctx context.Context) (bool, error) {
	var list corev1.SecretList
	if err := p.r.apiReader().List(ctx, &list, client.InNamespace(p.sc.Namespace), client.MatchingLabels{
		labelAppName: appNamePITRKeySnapshot, v1beta1.StandbyClusterUIDLabel: string(p.sc.UID), v1beta1.PITRBindingIDLabel: pitrBindingID(p.dest),
	}); err != nil {
		return false, fmt.Errorf("list standby key snapshots of %s: %w", pitrBindingID(p.dest), err)
	}
	var active []corev1.Secret
	for i := range list.Items {
		if s := &list.Items[i]; s.DeletionTimestamp == nil && !standbySnapshotReleased(s) {
			active = append(active, *s)
		}
	}
	out, rebuilt, _, _ := recoverPITRBindingsScoped(v1beta1.StandbyClusterUIDLabel, string(p.sc.UID), p.entries, active, map[string]bool{p.dest.String(): true}, nil, p.now)
	for _, id := range rebuilt {
		if id != pitrBindingID(p.dest) {
			continue
		}
		p.entries = append(p.entries, *findBindingIn(out, id))
		p.causes[id] = pitrBindingCauseRecovery
		for i := range active {
			p.byName[active[i].Name] = &active[i]
		}
		return true, nil
	}
	return false, nil
}

// createSnapshot creates entry's key snapshot holding passphrase, with its
// acceptance, before the status write that records entry Bound. An existing
// object of the name is adopted only when it is this standby's snapshot of
// the same archive incarnation and holds the same bytes: a crash between the
// create and the status write, or a snapshot an earlier release kept (its
// released label is removed). Anything else is reported (name held, or the
// API refusing the Secret) and the entry is not recorded. It never deletes
// or overwrites.
func (p *standbyBindingPass) createSnapshot(ctx context.Context, entry *v1beta1.PITRArchiveBinding, passphrase []byte) (bool, error) {
	if len(passphrase) == 0 {
		return false, nil
	}
	a, err := newPITRAcceptance(entry, passphrase, p.now)
	if err != nil {
		return false, fmt.Errorf("standby key snapshot %s: %w", entry.Encryption.KeySecretName, err)
	}
	raw, err := a.encode()
	if err != nil {
		return false, fmt.Errorf("standby key snapshot %s: %w", entry.Encryption.KeySecretName, err)
	}
	snap := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: entry.Encryption.KeySecretName, Namespace: p.sc.Namespace,
			Labels: standbyKeySnapshotLabels(p.sc, entry.Destination),
			Annotations: map[string]string{
				v1beta1.PITRDestinationAnnotation: entry.Destination,
				v1beta1.PITRAcceptedAnnotation:    raw,
			},
		},
		Immutable: boolPtr(true),
		Type:      corev1.SecretTypeOpaque,
		Data:      map[string][]byte{pitrKeySnapshotDataKey: append([]byte(nil), passphrase...)},
	}
	err = p.r.Create(ctx, snap)
	if err == nil {
		p.byName[snap.Name] = snap
		return true, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		// A quota, an admission policy or missing RBAC: a binding outcome
		// (KeySnapshotCreateFailed), not a reconcile error, so discovery
		// is still published.
		p.createErr = fmt.Sprintf("creating key snapshot Secret %s for binding %s failed: %v", snap.Name, entry.ID, err)
		return false, nil
	}
	var existing corev1.Secret
	if err := p.r.apiReader().Get(ctx, client.ObjectKeyFromObject(snap), &existing); err != nil {
		if apierrors.IsNotFound(err) {
			p.createErr = fmt.Sprintf("key snapshot Secret %s for binding %s existed at create and was gone at read; retrying", snap.Name, entry.ID)
			return false, nil
		}
		return false, fmt.Errorf("get standby key snapshot %s: %w", snap.Name, err)
	}
	if existing.DeletionTimestamp != nil || standbySnapshotIntegrityProblem(p.sc, entry, &existing) != "" ||
		!bytes.Equal(existing.Data[pitrKeySnapshotDataKey], passphrase) {
		detail := "is not this standby's snapshot of this archive with this key"
		if _, ok := existing.Annotations[v1beta1.PITRAcceptedAnnotation]; !ok {
			detail = "carries no acceptance annotation"
		}
		p.nameHeld = fmt.Sprintf("Secret %s, the key snapshot name of binding %s, exists and %s; nothing was created and the binding is not taken: do not delete it before you know whose key it holds; move it aside once that key is kept elsewhere", snap.Name, entry.ID, detail)
		return false, nil
	}
	if standbySnapshotReleased(&existing) {
		patch := client.MergeFromWithOptions(existing.DeepCopy(), client.MergeFromWithOptimisticLock{})
		delete(existing.Labels, v1beta1.PITRBindingReleasedLabel)
		if err := p.r.Patch(ctx, &existing, patch); err != nil {
			p.createErr = fmt.Sprintf("re-adopting released key snapshot Secret %s for binding %s failed: %v", existing.Name, entry.ID, err)
			return false, nil
		}
		p.readopted = existing.Name
	}
	p.byName[existing.Name] = &existing
	return true, nil
}

// drift compares the current Bound entry with spec.source.decryption: a
// change of mode (EncryptionChangeRefused), a missing Secret or key
// (KeySourceRemoved) or other passphrase bytes (KeyChangeRefused). The
// standby keeps reading with the binding in each case; each is a DR risk,
// because a restore reads the Secret, not the snapshot. None of them is
// fixed by a release (an archive has one key): the messages say to put the
// accepted key back.
func (p *standbyBindingPass) drift() (reason, text string) {
	e := p.current()
	if e == nil || e.Reason == v1beta1.PITRArchiveBindingReasonKeyMaterialLost {
		return "", ""
	}
	want := v1beta1.EncryptionModeNone
	if p.live.set {
		want = v1beta1.EncryptionModePassphrase
	}
	if want != e.Encryption.Mode {
		return v1beta1.ReasonEncryptionChangeRefused, fmt.Sprintf(
			"spec.source.decryption configures %s, but archive %s at %s was accepted as %s (binding %s); the standby keeps reading it as %s; set spec.source.decryption back to match the archive, which a restore from this prefix needs",
			want, e.ArchiveID, e.Destination, pitrIdentityLabel(e.Encryption), e.ID, e.Encryption.Mode)
	}
	if want != v1beta1.EncryptionModePassphrase {
		return "", ""
	}
	if p.live.missing != "" {
		p.keySourceRemoved = fmt.Sprintf("spec.source.decryption: %s (binding %s keeps reading with key snapshot %s)", p.live.missing, e.ID, e.Encryption.KeySecretName)
		return v1beta1.ReasonKeySourceRemoved, p.keySourceRemoved + "; restore the Secret with the archive's key, which a restore from this prefix needs (copy it from the key snapshot if you have no other copy)"
	}
	snap := p.byName[e.Encryption.KeySecretName]
	if snap == nil || bytes.Equal(snap.Data[pitrKeySnapshotDataKey], p.live.trimmed) {
		return "", ""
	}
	return v1beta1.ReasonKeyChangeRefused, fmt.Sprintf(
		"spec.source.decryption's passphrase (Secret %s key %s) is not the key accepted for archive %s at %s, kept in key snapshot %s; the standby keeps reading with the snapshot; put the accepted key back in the Secret, which a restore from this prefix needs (an archive has one key, so a release does not help)",
		p.live.secret, p.live.key, e.ArchiveID, e.Destination, e.Encryption.KeySecretName)
}

// condition computes PITRArchiveBindingReady: nil (removed) when the
// destination does not resolve and nothing is bound; otherwise the first of
// BindingLimitReached, KeySnapshotCreateFailed, EncryptionChangeRefused,
// KeySourceRemoved, KeyChangeRefused, KeyMaterialLost (of the current
// destination's binding), Authenticating (the current destination has no
// binding yet) and Bound, with the notes appended.
func (p *standbyBindingPass) condition() *metav1.Condition {
	if !p.destOK && len(p.entries) == 0 {
		return nil
	}
	cond := &metav1.Condition{Type: v1beta1.ConditionPITRArchiveBindingReady, ObservedGeneration: p.sc.Generation}
	set := func(status metav1.ConditionStatus, reason, msg string) {
		cond.Status, cond.Reason, cond.Message = status, reason, msg
	}
	// Only the current destination's binding decides the condition; a lost
	// key of an earlier one is a note (and its own Warning).
	cur := p.current()
	var lost, earlierLost []string
	for i := range p.entries {
		e := &p.entries[i]
		if e.Reason != v1beta1.PITRArchiveBindingReasonKeyMaterialLost {
			continue
		}
		line := fmt.Sprintf("binding %s: %s", e.ID, e.Message)
		if cur != nil && e.ID == cur.ID {
			lost = append(lost, line)
		} else {
			earlierLost = append(earlierLost, line)
		}
	}
	driftReason, driftText := p.drift()
	switch {
	case p.limit || len(p.overflow) > 0:
		var parts []string
		if p.limit {
			parts = append(parts, fmt.Sprintf("no binding slot for %s (at most %d bindings); the standby reads it with spec.source.decryption, unbound", p.dest, pitrArchiveBindingsMax))
		}
		if len(p.overflow) > 0 {
			parts = append(parts, fmt.Sprintf("accepted bindings %s could not be rebuilt (at most %d bindings)", strings.Join(p.overflow, ", "), pitrArchiveBindingsMax))
		}
		set(metav1.ConditionFalse, v1beta1.ReasonBindingLimitReached, strings.Join(parts, "; ")+"; release bindings that are no longer needed ("+p.releaseCommand("<id>")+"; a release keeps the key snapshot)")
	case cur == nil && p.createErr != "":
		set(metav1.ConditionFalse, v1beta1.ReasonKeySnapshotCreateFailed, p.createErr+"; the standby reads the archive with spec.source.decryption, unbound, and retries every scan")
	case driftReason != "":
		set(metav1.ConditionFalse, driftReason, driftText)
	case len(lost) > 0:
		set(metav1.ConditionFalse, string(v1beta1.PITRArchiveBindingReasonKeyMaterialLost), strings.Join(lost, "; "))
	case cur == nil && p.destOK:
		msg := fmt.Sprintf("binding %s for %s is taken by the first scan that verifies the archive's descriptor (see SourceConfigKnown)", pitrBindingID(p.dest), p.dest)
		if p.nameHeld != "" {
			msg = p.nameHeld
		}
		set(metav1.ConditionUnknown, string(v1beta1.PITRArchiveBindingReasonAuthenticating), msg)
	case cur == nil:
		set(metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound), fmt.Sprintf("%d earlier binding(s) kept until released", len(p.entries)))
	default:
		msg := fmt.Sprintf("binding %s for %s: archive %s (%s)", cur.ID, cur.Destination, cur.ArchiveID, pitrCandidateLabel(cur.Encryption))
		if n := len(p.entries) - 1; n > 0 {
			msg += fmt.Sprintf("; %d earlier binding(s) kept until released", n)
		}
		set(metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound), msg)
	}
	var notes []string
	for _, l := range earlierLost {
		notes = append(notes, "earlier key material lost: "+l)
	}
	for _, n := range p.notes {
		notes = append(notes, fmt.Sprintf("key snapshot %s is unreadable: %s (never deleted by the operator)", n.secret, n.detail))
	}
	if len(notes) > 0 {
		cond.Message += "; " + strings.Join(notes, "; ")
	}
	cond.Message = truncateConditionMessage(cond.Message)
	return cond
}

// sortedEntries is the pass's list in the order it is stored (by id).
func (p *standbyBindingPass) sortedEntries() []v1beta1.PITRArchiveBinding {
	out := append([]v1beta1.PITRArchiveBinding(nil), p.entries...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) == 0 {
		return nil
	}
	return out
}

// standbyLogName is the standby's log identity, namespace/name.
func standbyLogName(sc *v1beta1.MysqlStandbyCluster) string {
	return sc.Namespace + "/" + sc.Name
}

// emit logs entry changes and emits the edge-triggered Events, after the
// status write that recorded them.
func (p *standbyBindingPass) emit(ctx context.Context, beforeCond, cond *metav1.Condition) {
	logger := log.FromContext(ctx)
	rec := p.r.Recorder
	sc := p.sc
	for i := range p.entries {
		e := &p.entries[i]
		prev := findBindingIn(p.base, e.ID)
		if prev != nil && prev.State == e.State && prev.Reason == e.Reason && prev.ArchiveID == e.ArchiveID && prev.Encryption == e.Encryption {
			continue
		}
		cause := p.causes[e.ID]
		logger.Info(logMsgStandbyBindingChanged, "standby", standbyLogName(sc), "bindingID", e.ID, "destination", e.Destination,
			"archiveID", e.ArchiveID, "state", string(e.State), "reason", string(e.Reason),
			"keySecretName", e.Encryption.KeySecretName, "cause", cause)
		switch {
		case prev == nil && cause == standbyBindingCauseScan:
			how := cause
			if p.readopted != "" && p.readopted == e.Encryption.KeySecretName {
				how += ", re-adopting the released key snapshot"
			}
			rec.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBound, "binding %s for %s is Bound to archive %s (%s) by %s",
				e.ID, e.Destination, e.ArchiveID, pitrCandidateLabel(e.Encryption), how)
		case e.Reason == v1beta1.PITRArchiveBindingReasonKeyMaterialLost && (prev == nil || prev.Reason != e.Reason):
			rec.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeyMaterialLost, "binding %s: %s", e.ID, e.Message)
		}
	}
	if cond == nil {
		return
	}
	edge := beforeCond == nil || beforeCond.Reason != cond.Reason || beforeCond.Message != cond.Message
	if edge && cond.Status == metav1.ConditionFalse {
		switch cond.Reason {
		case v1beta1.ReasonEncryptionChangeRefused:
			rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveEncryptionChangeRefused, cond.Message)
		case v1beta1.ReasonKeyChangeRefused:
			rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeyChangeRefused, cond.Message)
		case v1beta1.ReasonKeySourceRemoved:
			rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeySourceRemoved, cond.Message)
		case v1beta1.ReasonBindingLimitReached:
			rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveBindingLimitReached, cond.Message)
		}
	}
	old := ""
	if beforeCond != nil {
		old = beforeCond.Message
	}
	for _, n := range p.notes {
		if !strings.Contains(old, "key snapshot "+n.secret+" is unreadable") {
			rec.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeySnapshotReadFailed,
				"key snapshot %s is unreadable: %s; it is never used for recovery and never deleted by the operator", n.secret, n.detail)
		}
	}
}

// standbyReleaseOutcome is what processStandbyRelease did.
type standbyReleaseOutcome int

const (
	// standbyReleaseNone: no release annotation, or one already handled.
	standbyReleaseNone standbyReleaseOutcome = iota
	// standbyReleaseDone: the binding (if any) left the status and its
	// snapshots are labelled released; sc holds the stored object.
	standbyReleaseDone
	// standbyReleaseConflict: the standby or a snapshot changed under the
	// release; retried shortly.
	standbyReleaseConflict
)

// processStandbyRelease handles the release annotation. A malformed or
// unconfirmed value is rejected (Warning, annotation removed). A valid one
// removes the binding from the stored status (a resourceVersion-conditioned
// write that also turns PITRArchiveBindingReady Unknown when it was the
// current destination's), then labels every snapshot of the binding id, and
// the one the entry named, released, which keeps them out of recovery and
// integrity but never deletes them, then records the release and removes the
// annotation. A crash in between finishes on the next pass, which handles
// the annotation before recovery could rebuild the binding.
func (r *MysqlStandbyClusterReconciler) processStandbyRelease(ctx context.Context, sc *v1beta1.MysqlStandbyCluster) (standbyReleaseOutcome, error) {
	value, ok := sc.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]
	if !ok {
		return standbyReleaseNone, nil
	}
	logger := log.FromContext(ctx)
	id, err := parsePITRBindingReleaseFor(value, sc.Name, string(sc.UID))
	if err != nil {
		r.Recorder.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveBindingReleaseRejected,
			"release annotation %s rejected and removed: %s", v1beta1.ReleasePITRArchiveBindingAnnotation, err.Error())
		if _, err := r.removeStandbyReleaseAnnotation(ctx, sc, value); err != nil {
			return standbyReleaseNone, err
		}
		// sc keeps its resourceVersion: a status write based on it
		// conflicts rather than overwrite what it has not read.
		delete(sc.Annotations, v1beta1.ReleasePITRArchiveBindingAnnotation)
		return standbyReleaseNone, nil
	}

	reader := r.apiReader()
	var fresh v1beta1.MysqlStandbyCluster
	if err := reader.Get(ctx, client.ObjectKeyFromObject(sc), &fresh); err != nil {
		if apierrors.IsNotFound(err) {
			return standbyReleaseConflict, nil
		}
		return standbyReleaseNone, fmt.Errorf("get standby for release: %w", err)
	}
	if fresh.UID != sc.UID || fresh.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation] != value {
		return standbyReleaseConflict, nil
	}
	var released *v1beta1.PITRArchiveBinding
	kept := make([]v1beta1.PITRArchiveBinding, 0, len(fresh.Status.PITRArchiveBindings))
	for i := range fresh.Status.PITRArchiveBindings {
		e := fresh.Status.PITRArchiveBindings[i]
		if e.ID == id {
			released = e.DeepCopy()
			continue
		}
		kept = append(kept, e)
	}
	if released != nil {
		if len(kept) == 0 {
			kept = nil
		}
		fresh.Status.PITRArchiveBindings = kept
		if d, ok := standbyDestination(&fresh); ok && pitrBindingID(d) == id {
			now := metav1.Now()
			msg := fmt.Sprintf("binding %s was released; the next scan binds the archive at %s with spec.source.decryption", id, d)
			c := metav1.Condition{Type: v1beta1.ConditionPITRArchiveBindingReady, Status: metav1.ConditionUnknown,
				Reason: string(v1beta1.PITRArchiveBindingReasonAuthenticating), Message: msg, ObservedGeneration: fresh.Generation, LastTransitionTime: now}
			setCondition(&fresh.Status.Conditions, c)
			if ready := meta.FindStatusCondition(fresh.Status.Conditions, v1beta1.ConditionReady); ready != nil && ready.Status == metav1.ConditionTrue {
				c.Type = v1beta1.ConditionReady
				setCondition(&fresh.Status.Conditions, c)
			}
		}
		if err := r.Status().Update(ctx, &fresh); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return standbyReleaseConflict, nil
			}
			return standbyReleaseNone, fmt.Errorf("remove released binding %s from status: %w", id, err)
		}
	}

	var list corev1.SecretList
	if err := reader.List(ctx, &list, client.InNamespace(sc.Namespace), client.MatchingLabels{
		labelAppName: appNamePITRKeySnapshot, v1beta1.StandbyClusterUIDLabel: string(sc.UID), v1beta1.PITRBindingIDLabel: id,
	}); err != nil {
		return standbyReleaseNone, fmt.Errorf("list standby key snapshots of %s: %w", id, err)
	}
	snaps := list.Items
	if released != nil && released.Encryption.KeySecretName != "" {
		// The entry's own snapshot also when its labels were edited.
		listed := false
		for i := range snaps {
			listed = listed || snaps[i].Name == released.Encryption.KeySecretName
		}
		if !listed {
			var s corev1.Secret
			err := reader.Get(ctx, types.NamespacedName{Namespace: sc.Namespace, Name: released.Encryption.KeySecretName}, &s)
			switch {
			case err == nil:
				snaps = append(snaps, s)
			case !apierrors.IsNotFound(err):
				return standbyReleaseNone, fmt.Errorf("get standby key snapshot %s: %w", released.Encryption.KeySecretName, err)
			}
		}
	}
	destination := ""
	if released != nil {
		destination = released.Destination
	}
	var names []string
	for i := range snaps {
		s := &snaps[i]
		if destination == "" {
			destination = s.Annotations[v1beta1.PITRDestinationAnnotation]
		}
		names = append(names, s.Name)
		if standbySnapshotReleased(s) {
			continue
		}
		patch := client.MergeFromWithOptions(s.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if s.Labels == nil {
			s.Labels = map[string]string{}
		}
		s.Labels[v1beta1.PITRBindingReleasedLabel] = "true"
		if err := r.Patch(ctx, s, patch); err != nil {
			switch {
			case apierrors.IsNotFound(err):
			case apierrors.IsConflict(err):
				return standbyReleaseConflict, nil
			default:
				return standbyReleaseNone, fmt.Errorf("label standby key snapshot %s released: %w", s.Name, err)
			}
		}
	}
	sort.Strings(names)

	// Recorded before the annotation is removed, so a lost race there
	// cannot leave the release unrecorded.
	logger.Info(logMsgStandbyBindingReleased, "standby", standbyLogName(sc), "bindingID", id, "destination", destination, "keptSnapshots", names)
	switch {
	case released == nil && len(names) == 0:
		r.Recorder.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBindingReleased,
			"release of binding %s: no binding or key snapshot of this standby matches; nothing changed", id)
	case released == nil:
		r.Recorder.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBindingReleased,
			"binding %s (%s) is released; its key snapshots %s are kept, labelled %s=true", id, destination, strings.Join(names, ", "), v1beta1.PITRBindingReleasedLabel)
	default:
		r.Recorder.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBindingReleased,
			"binding %s (%s) released; its key snapshots %s are kept, labelled %s=true (delete them yourself only once the key is kept elsewhere); the next scan binds the archive at the current destination with spec.source.decryption",
			id, destination, strings.Join(names, ", "), v1beta1.PITRBindingReleasedLabel)
	}

	patched, err := r.removeStandbyReleaseAnnotation(ctx, &fresh, value)
	if err != nil {
		return standbyReleaseNone, err
	}
	if patched == nil {
		// Changed meanwhile: the release (now a no-op) and the removal
		// are retried before any scan can bind again.
		return standbyReleaseConflict, nil
	}
	*sc = *patched
	return standbyReleaseDone, nil
}

// removeStandbyReleaseAnnotation removes the release annotation when it
// still holds value: a fresh read and an optimistic-lock patch, so a newer
// request written meanwhile is never erased. It returns the patched object,
// or nil when nothing was removed (the standby is gone, the annotation
// changed, or the patch lost a race).
func (r *MysqlStandbyClusterReconciler) removeStandbyReleaseAnnotation(ctx context.Context, sc *v1beta1.MysqlStandbyCluster, value string) (*v1beta1.MysqlStandbyCluster, error) {
	var fresh v1beta1.MysqlStandbyCluster
	if err := r.apiReader().Get(ctx, client.ObjectKeyFromObject(sc), &fresh); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get standby to remove the release annotation: %w", err)
	}
	if got, ok := fresh.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]; fresh.UID != sc.UID || !ok || got != value {
		return nil, nil
	}
	patch := client.MergeFromWithOptions(fresh.DeepCopy(), client.MergeFromWithOptimisticLock{})
	delete(fresh.Annotations, v1beta1.ReleasePITRArchiveBindingAnnotation)
	if err := r.Patch(ctx, &fresh, patch); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("remove release annotation: %w", err)
	}
	return &fresh, nil
}

// standbyReleaseRequested admits an update that sets the release
// annotation (also to an empty value) or changes its value. Removing it
// does not wake the reconciler: the operator removes it itself.
func standbyReleaseRequested() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			v, ok := e.ObjectNew.GetAnnotations()[v1beta1.ReleasePITRArchiveBindingAnnotation]
			old, had := e.ObjectOld.GetAnnotations()[v1beta1.ReleasePITRArchiveBindingAnnotation]
			return ok && (!had || v != old)
		},
	}
}
