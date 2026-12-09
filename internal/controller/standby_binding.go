package controller

// The standby's PITR archive read binding (#267). A MysqlStandbyCluster
// binds each source archive it reads to the encryption identity the first
// scan that verified the archive's descriptor accepted, as a group binds the
// archives it reads (#203): the passphrase is copied into an immutable,
// ownerless key snapshot Secret with an acceptance annotation, and every
// later scan reads with the snapshot. An edit of spec.source.decryption, or
// of the Secret it names, is reported on PITRArchiveBindingReady and never
// changes what the standby reads. Unlike a group's, a standby's binding is
// proven by the scan itself (no check Job: the operator reads the bucket),
// its entries are only ever Bound, and it can be released while it is in
// use, because nothing mounts the snapshot.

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
)

const (
	// standbyKeySnapshotNameDomain prefixes the standby snapshot name hash.
	standbyKeySnapshotNameDomain = "bloodraven-standby-pitr-key-v1\x00"
	// standbyBindingConflictRequeue is the requeue after a release or a
	// binding status write lost a race with another writer.
	standbyBindingConflictRequeue = time.Second

	// logMsgStandbyBindingChanged: INFO {mysqlstandbycluster, bindingID,
	// destination, archiveID, state, reason, keySecretName, cause}.
	logMsgStandbyBindingChanged = "standby pitr archive binding changed"
	// logMsgStandbyBindingReleased: INFO {mysqlstandbycluster, bindingID,
	// destination}.
	logMsgStandbyBindingReleased = "standby pitr archive binding released"

	// standbyBindingCauseScan: a scan verified the archive's descriptor
	// with the key (the standby's proof).
	standbyBindingCauseScan = "scan"
)

// standbyKeySnapshotName is the key snapshot of the standby's binding of
// archive archiveID at destination: msc-<standby>-pitr-key-<h10>, where h10
// is the first 10 hex digits of SHA-256(domain ‖ standby uid ‖ "\0" ‖
// destination ‖ "\0" ‖ archiveID). An archive has exactly one key, and a
// standby snapshots only a key its scan already verified, so the name needs
// no key material: it reveals nothing about the passphrase. The uid keeps a
// re-created standby of the same name off its predecessor's snapshots.
func standbyKeySnapshotName(sc *v1beta1.MysqlStandbyCluster, destination, archiveID string) string {
	h := sha256.New()
	h.Write([]byte(standbyKeySnapshotNameDomain))
	h.Write([]byte(sc.UID))
	h.Write([]byte{0})
	h.Write([]byte(destination))
	h.Write([]byte{0})
	h.Write([]byte(archiveID))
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

// standbySnapshotIntegrityProblem explains why s does not hold entry's
// accepted key, or "".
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

// standbyReadKey is what one scan reads the source archive with.
type standbyReadKey struct {
	// passphrase is the key (trimmed); nil for None, or when a bound
	// archive's key is lost and spec.source.decryption has none either.
	passphrase []byte
	// encryption is the identity the scan expects of the descriptor.
	encryption pitrarchive.EncryptionIdentity
	// archiveID and sourceUID are the bound archive's ("" before a
	// binding): a scan refuses another archive at the destination.
	archiveID string
	sourceUID types.UID
	// bound: the scan reads with the binding (its snapshot, or None).
	bound bool
	// configErr: there is no binding and spec.source.decryption's Secret
	// or key is missing (BucketReadable=False/ConfigError, as before
	// bindings existed).
	configErr error
}

// standbyBindingPass is one reconcile's work on a standby's bindings: it
// releases, recovers and checks them before the scan (newStandbyBindingPass),
// picks the key the scan reads with, takes or repairs the binding of the
// current destination from the scan's verdict (observe), and computes
// PITRArchiveBindingReady (condition).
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
	// unusable: pitrIntegrityNotFound (re-created from a verifying
	// spec.source.decryption key) or pitrIntegrityInvalid (never touched).
	lost    pitrIntegrity
	lostWhy string

	limit            bool
	overflow         []string
	nameHeld         string
	recreated        []string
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
	if e.State != v1beta1.PITRArchiveBindingBound || e.Reason != reason {
		e.LastTransitionTime = &metav1.Time{Time: p.now}
	}
	e.State, e.Reason, e.Message = v1beta1.PITRArchiveBindingBound, reason, truncatePITRMessage(message)
	p.causes[e.ID] = cause
}

// newStandbyBindingPass prepares the pass: recovery of entries whose
// accepted snapshot survived a status loss, the integrity of every encrypted
// entry's snapshot, and the key the scan reads with.
func (r *MysqlStandbyClusterReconciler) newStandbyBindingPass(ctx context.Context, sc *v1beta1.MysqlStandbyCluster) (*standbyBindingPass, error) {
	p := &standbyBindingPass{r: r, sc: sc, now: time.Now(), causes: map[string]string{}, byName: map[string]*corev1.Secret{}}
	s3 := &sc.Spec.Source.S3
	if d, err := pitrarchive.NewS3Destination(s3.Bucket, s3.Prefix, s3.EndpointURL); err == nil {
		// buildStoreCfg refuses a bucket root the same way.
		if dir := path.Dir(d.KeyPrefix); dir != "." && dir != "" {
			p.dest, p.destOK = d, true
		}
	}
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
	for i := range list.Items {
		p.byName[list.Items[i].Name] = &list.Items[i]
	}

	// Recovery: an accepted snapshot rebuilds the Bound entry of a
	// destination that has none (after a status loss, or a crash between
	// the snapshot's creation and the status write).
	inUse := map[string]bool{}
	if p.destOK {
		inUse[p.dest.String()] = true
	}
	var rebuilt []string
	p.entries, rebuilt, p.overflow, p.notes = recoverPITRBindingsScoped(v1beta1.StandbyClusterUIDLabel, string(sc.UID), p.entries, list.Items, inUse, nil, p.now)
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
			// A bound standby does not need the Secret to read, but the
			// drift it reports cannot be judged: retry rather than write a
			// condition computed without it.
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
// gone, terminating or no longer verifies, so a lagging cache never
// resurrects a binding a release just removed.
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
		if err == nil && s.DeletionTimestamp == nil && standbySnapshotIntegrityProblem(p.sc, e, &s) == "" {
			p.causes[id] = pitrBindingCauseRecovery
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
// lagging cache never raises KeyMaterialLost. Nothing is ever deleted. The
// current destination's missing snapshot is left to observe, which
// re-creates it when spec.source.decryption verifies the bound archive.
func (p *standbyBindingPass) checkIntegrity(ctx context.Context) error {
	for i := range p.entries {
		e := &p.entries[i]
		if e.Encryption.Mode != v1beta1.EncryptionModePassphrase {
			continue
		}
		res, why := pitrIntegrityOK, ""
		if cached := p.byName[e.Encryption.KeySecretName]; cached == nil || standbySnapshotIntegrityProblem(p.sc, e, cached) != "" {
			var s corev1.Secret
			err := p.r.apiReader().Get(ctx, types.NamespacedName{Namespace: p.sc.Namespace, Name: e.Encryption.KeySecretName}, &s)
			switch {
			case apierrors.IsNotFound(err):
				res, why = pitrIntegrityNotFound, fmt.Sprintf("key snapshot Secret %s is missing", e.Encryption.KeySecretName)
			case err != nil:
				return fmt.Errorf("get standby key snapshot %s: %w", e.Encryption.KeySecretName, err)
			default:
				if why = standbySnapshotIntegrityProblem(p.sc, e, &s); why != "" {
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
			if msg := p.keyMaterialLostMessage(e, res, why); e.Reason != v1beta1.PITRArchiveBindingReasonKeyMaterialLost || e.Message != msg {
				p.setState(e, v1beta1.PITRArchiveBindingReasonKeyMaterialLost, msg, cause)
			}
		}
	}
	return nil
}

// keyMaterialLostMessage explains a lost key and the way back.
func (p *standbyBindingPass) keyMaterialLostMessage(e *v1beta1.PITRArchiveBinding, res pitrIntegrity, why string) string {
	if res == pitrIntegrityNotFound {
		return fmt.Sprintf("%s; it held the accepted key of archive %s: restore it from a backup of it, or set spec.source.decryption to the original passphrase while the standby reads %s so the operator re-creates it",
			why, e.ArchiveID, e.Destination)
	}
	return fmt.Sprintf("%s; it no longer passes the check of the accepted key of archive %s: do not delete it, it may hold the only copy of that key in this cluster; restore its labels and annotations, or its bytes, from a backup of it, or, once the original passphrase is safely kept elsewhere, release the binding (%s) so the next scan binds spec.source.decryption again",
		why, e.ArchiveID, p.releaseCommand(e.ID))
}

// releaseCommand is the release annotation for binding id.
func (p *standbyBindingPass) releaseCommand(id string) string {
	return v1beta1.ReleasePITRArchiveBindingAnnotation + "=" + actionvalue.Format(id, actionvalue.ConfirmPairs(p.sc.Name, string(p.sc.UID))...)
}

// selectReadKey picks what the scan reads with. A Bound entry of the
// current destination is read with its own identity: its snapshot, or None.
// When its snapshot is unusable the scan reads with spec.source.decryption
// (re-creating the snapshot when that verifies the bound archive). Without
// a binding the scan reads with spec.source.decryption, as it always did.
func (p *standbyBindingPass) selectReadKey() {
	e := p.current()
	if e == nil {
		if !p.live.set {
			p.read = standbyReadKey{encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionNone}}
			return
		}
		p.read = standbyReadKey{encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionPassphrase, Algorithm: pitrarchive.AlgorithmAES256GCM}}
		if p.live.missing != "" {
			p.read.configErr = errors.New(p.live.missing)
			return
		}
		p.read.passphrase = p.live.trimmed
		return
	}
	p.read = standbyReadKey{
		encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionMode(e.Encryption.Mode), Algorithm: string(e.Encryption.Algorithm)},
		archiveID:  e.ArchiveID,
		bound:      true,
	}
	if e.Source != nil {
		p.read.sourceUID = e.Source.UID
	}
	if e.Encryption.Mode != v1beta1.EncryptionModePassphrase {
		return
	}
	if p.lost == pitrIntegrityOK {
		if s := p.byName[e.Encryption.KeySecretName]; s != nil {
			p.read.passphrase = append([]byte(nil), s.Data[pitrKeySnapshotDataKey]...)
			return
		}
	}
	p.read.bound = false
	p.read.passphrase = p.live.trimmed
}

// observe applies a scan's verdict to the current destination's binding:
// a verified descriptor binds a destination that has none (snapshot first,
// with its acceptance, then the status write), and re-creates a bound
// archive's missing snapshot from the spec.source.decryption key it was
// read with. A refusal of the archive the standby is bound to gets the
// release hint.
func (p *standbyBindingPass) observe(ctx context.Context, result *standbyScanResult) error {
	if !p.destOK || result == nil {
		return nil
	}
	e := p.current()
	if refusal := result.ArchiveRefusal; refusal != nil && e != nil && p.read.bound {
		switch refusal.reason {
		case v1beta1.ReasonArchiveIdentityMismatch, string(v1beta1.PITRArchiveRefusalReasonArchiveKeyMismatch),
			string(v1beta1.PITRArchiveRefusalReasonArchiveEncryptionMismatch):
			refusal.message = fmt.Sprintf("%s; binding %s accepted archive %s (%s) at this destination: if the source replaced its archive there, release the binding (%s) so the next scan binds the new one",
				refusal.message, e.ID, e.ArchiveID, pitrCandidateLabel(e.Encryption), p.releaseCommand(e.ID))
		}
	}
	desc := result.Descriptor
	if desc == nil {
		return nil
	}
	if e != nil {
		if e.Encryption.Mode != v1beta1.EncryptionModePassphrase || p.lost == pitrIntegrityOK || desc.ArchiveID != e.ArchiveID {
			return nil
		}
		// The bound archive verified with spec.source.decryption's key:
		// that key is the accepted one (an archive has one key).
		switch p.lost {
		case pitrIntegrityNotFound:
			created, err := p.createSnapshot(ctx, e, p.read.passphrase)
			if err != nil {
				return err
			}
			if created {
				p.recreated = append(p.recreated, e.Encryption.KeySecretName)
				p.setState(e, v1beta1.PITRArchiveBindingReasonBound, "", pitrBindingCauseC3)
			}
		case pitrIntegrityInvalid:
			p.setState(e, v1beta1.PITRArchiveBindingReasonKeyMaterialLost,
				p.keyMaterialLostMessage(e, pitrIntegrityInvalid, p.lostWhy)+"; spec.source.decryption verifies the archive, so the standby reads with it meanwhile", pitrBindingCauseIntegrity)
		}
		return nil
	}
	if len(p.entries) >= pitrArchiveBindingsMax {
		p.limit = true
		return nil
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
		ne.Encryption.KeySecretName = standbyKeySnapshotName(p.sc, ne.Destination, ne.ArchiveID)
		created, err := p.createSnapshot(ctx, &ne, p.read.passphrase)
		if err != nil {
			return err
		}
		if !created {
			return nil
		}
	}
	p.entries = append(p.entries, ne)
	p.causes[ne.ID] = standbyBindingCauseScan
	return nil
}

// createSnapshot creates entry's key snapshot holding passphrase, with its
// acceptance, before the status write that records entry Bound. An existing
// object of the name is adopted only when it is this standby's snapshot of
// the same archive and holds the same bytes (a crash between the create and
// the status write); otherwise nothing is created, the name is reported
// held and the entry is not recorded. It never deletes or overwrites.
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
		return false, fmt.Errorf("create standby key snapshot %s: %w", snap.Name, err)
	}
	var existing corev1.Secret
	if err := p.r.apiReader().Get(ctx, client.ObjectKeyFromObject(snap), &existing); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get standby key snapshot %s: %w", snap.Name, err)
	}
	if existing.DeletionTimestamp == nil && standbySnapshotIntegrityProblem(p.sc, entry, &existing) == "" &&
		bytes.Equal(existing.Data[pitrKeySnapshotDataKey], passphrase) {
		p.byName[existing.Name] = &existing
		return true, nil
	}
	p.nameHeld = fmt.Sprintf("Secret %s, the key snapshot name of binding %s, is held by an object that is not its snapshot; nothing was created and the binding is not taken: move that Secret aside", snap.Name, entry.ID)
	return false, nil
}

// drift compares the current Bound entry with spec.source.decryption: a
// change of mode (EncryptionChangeRefused) or of passphrase bytes
// (KeyChangeRefused). A missing Secret or key is no drift: it is recorded
// in keySourceRemoved, and the snapshot still serves.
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
			"spec.source.decryption configures %s, but archive %s at %s was accepted as %s (binding %s); the standby keeps reading it as %s; to accept another identity, release the binding (%s)",
			want, e.ArchiveID, e.Destination, pitrIdentityLabel(e.Encryption), e.ID, e.Encryption.Mode, p.releaseCommand(e.ID))
	}
	if want != v1beta1.EncryptionModePassphrase {
		return "", ""
	}
	if p.live.missing != "" {
		p.keySourceRemoved = fmt.Sprintf("spec.source.decryption: %s (binding %s keeps using key snapshot %s)", p.live.missing, e.ID, e.Encryption.KeySecretName)
		return "", ""
	}
	snap := p.byName[e.Encryption.KeySecretName]
	if snap == nil || bytes.Equal(snap.Data[pitrKeySnapshotDataKey], p.live.trimmed) {
		return "", ""
	}
	return v1beta1.ReasonKeyChangeRefused, fmt.Sprintf(
		"spec.source.decryption's passphrase (Secret %s key %s) is not the key accepted for archive %s at %s, kept in key snapshot %s; the standby keeps reading with the snapshot; restore the Secret, or release the binding (%s) to accept the Secret's key",
		p.live.secret, p.live.key, e.ArchiveID, e.Destination, e.Encryption.KeySecretName, p.releaseCommand(e.ID))
}

// condition computes PITRArchiveBindingReady: nil (removed) when the
// destination does not resolve and nothing is bound; otherwise the first of
// BindingLimitReached, EncryptionChangeRefused, KeyChangeRefused,
// KeyMaterialLost (of the current destination's binding), Authenticating
// (the current destination has no binding yet) and Bound, with the notes
// appended.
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
		set(metav1.ConditionFalse, v1beta1.ReasonBindingLimitReached, strings.Join(parts, "; ")+"; release bindings that are no longer needed ("+p.releaseCommand("<id>")+")")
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
	if p.keySourceRemoved != "" {
		notes = append(notes, "key source removed: "+p.keySourceRemoved)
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
		if cause == "" {
			cause = pitrBindingCauseInput
		}
		logger.Info(logMsgStandbyBindingChanged, "mysqlstandbycluster", sc.Name, "bindingID", e.ID, "destination", e.Destination,
			"archiveID", e.ArchiveID, "state", string(e.State), "reason", string(e.Reason),
			"keySecretName", e.Encryption.KeySecretName, "cause", cause)
		switch {
		case prev == nil && cause == standbyBindingCauseScan:
			rec.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBound, "binding %s for %s is Bound to archive %s (%s) by %s",
				e.ID, e.Destination, e.ArchiveID, pitrCandidateLabel(e.Encryption), cause)
		case e.Reason == v1beta1.PITRArchiveBindingReasonKeyMaterialLost && (prev == nil || prev.Reason != e.Reason):
			rec.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeyMaterialLost, "binding %s: %s", e.ID, e.Message)
		}
	}
	for _, name := range p.recreated {
		rec.Eventf(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeySnapshotRecreated,
			"key snapshot %s was missing and was re-created from spec.source.decryption, which verified the bound archive", name)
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
		case v1beta1.ReasonBindingLimitReached:
			rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveBindingLimitReached, cond.Message)
		}
	}
	old := ""
	if beforeCond != nil {
		old = beforeCond.Message
	}
	if k := p.keySourceRemoved; k != "" && !strings.Contains(old, "key source removed: "+k) {
		rec.Event(sc, corev1.EventTypeWarning, v1beta1.EventPITRArchiveKeySourceRemoved, k)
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
	// snapshots were deleted; sc holds the stored object.
	standbyReleaseDone
	// standbyReleaseConflict: the standby or a snapshot changed under the
	// release; retried shortly.
	standbyReleaseConflict
)

// processStandbyRelease handles the release annotation. A malformed or
// unconfirmed value is rejected (Warning, annotation removed). A valid one
// removes the binding from the stored status (a resourceVersion-conditioned
// write), then deletes every snapshot labelled with its id (with
// preconditions), then removes the annotation; a crash in between finishes
// the release on the next pass, which handles the annotation before
// recovery can rebuild the binding. sc is refreshed from the server.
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
		// sc keeps its resourceVersion: a binding status write based on it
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
	destination := ""
	kept := make([]v1beta1.PITRArchiveBinding, 0, len(fresh.Status.PITRArchiveBindings))
	for _, e := range fresh.Status.PITRArchiveBindings {
		if e.ID == id {
			destination = e.Destination
			continue
		}
		kept = append(kept, e)
	}
	if len(kept) != len(fresh.Status.PITRArchiveBindings) {
		if len(kept) == 0 {
			kept = nil
		}
		fresh.Status.PITRArchiveBindings = kept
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
	for i := range list.Items {
		s := &list.Items[i]
		if destination == "" {
			destination = s.Annotations[v1beta1.PITRDestinationAnnotation]
		}
		uid, rv := s.UID, s.ResourceVersion
		if err := r.Delete(ctx, s, client.Preconditions{UID: &uid, ResourceVersion: &rv}); err != nil {
			switch {
			case apierrors.IsNotFound(err):
			case apierrors.IsConflict(err):
				return standbyReleaseConflict, nil
			default:
				return standbyReleaseNone, fmt.Errorf("delete standby key snapshot %s: %w", s.Name, err)
			}
		}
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
	fresh.ObjectMeta = patched.ObjectMeta
	logger.Info(logMsgStandbyBindingReleased, "mysqlstandbycluster", sc.Name, "bindingID", id, "destination", destination)
	r.Recorder.Eventf(sc, corev1.EventTypeNormal, v1beta1.EventPITRArchiveBindingReleased,
		"binding %s (%s) released; its key snapshots were deleted; the next scan binds the archive at the current destination with spec.source.decryption", id, destination)
	*sc = fresh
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
// annotation or changes its value. Removing it does not wake the
// reconciler: the operator removes it itself.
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
			return ok && v != e.ObjectOld.GetAnnotations()[v1beta1.ReleasePITRArchiveBindingAnnotation]
		},
	}
}

// standbyBindingCondition returns sc's stored PITRArchiveBindingReady.
func standbyBindingCondition(sc *v1beta1.MysqlStandbyCluster) *metav1.Condition {
	return meta.FindStatusCondition(sc.Status.Conditions, v1beta1.ConditionPITRArchiveBindingReady)
}
