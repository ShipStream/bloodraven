package controller

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

// A promotion watermark above maxPromotionGtidAnnotationBytes does not fit
// the out-of-band annotation. It is stored in a ConfigMap of its own, and
// the annotations name it (PromotionGtidExecutedRefAnnotation): by the
// SHA-256 of the set, so the object's name follows from the group's name,
// the group's UID and the set, the object never changes once written, and
// a reader proves what it read. The annotations stay the one ordered copy
// of the record (mergeFailoverRecord); the ConfigMap only holds the bytes
// they name.
//
// The operator never deletes a watermark ConfigMap. A writer reuses the
// object of a set it stores again (Put) without writing it, so a delete,
// whatever it is conditioned on, can remove an object between a writer's
// proof that it exists and the patch that names it, and the reference then
// names nothing. No precondition the API offers covers both the delete and
// that later patch of another object. The objects are controlled by the
// group, so the garbage collector removes them with it; until then every
// distinct oversized watermark the group recorded stays (at most
// maxFailoverWatermarkObjectBytes each).
const (
	// failoverWatermarkResource is the ResourceLabel value of a failover
	// watermark ConfigMap.
	failoverWatermarkResource = "failover-watermark"
	// failoverWatermarkDataKey is the binaryData key that holds the
	// gzip-compressed GTID set.
	failoverWatermarkDataKey = "promotion-gtid-executed.gz"
	// failoverWatermarkForKey, failoverWatermarkSHAKey and
	// failoverWatermarkBytesKey are the data keys that repeat the
	// reference, for a person or a script that reads the object: the
	// event the object was first written for (a later event that reaches
	// the same set reuses it), the set's SHA-256 and its length.
	failoverWatermarkForKey   = "for"
	failoverWatermarkSHAKey   = "sha256"
	failoverWatermarkBytesKey = "bytes"
	// maxFailoverWatermarkObjectBytes bounds the compressed set: a
	// ConfigMap holds 1 MiB in all. GTID sets compress to about a third,
	// so this is a set of about 2.5 MiB, more than the group's status
	// could carry beside its per-site sets.
	maxFailoverWatermarkObjectBytes = 900 << 10
	// maxFailoverWatermarkBytes bounds the decompressed set a reader
	// accepts, whatever the reference says.
	maxFailoverWatermarkBytes = 16 << 20
)

// errFailoverWatermarkUnavailable says the ConfigMap a reference names is
// missing or does not hold the set the reference names. It is not a
// transient error: reading again gives the same answer until someone
// restores the object.
var errFailoverWatermarkUnavailable = errors.New("the failover watermark ConfigMap is missing or does not match its reference")

// errFailoverWatermarkTooLarge says a watermark exceeds what the ConfigMap
// can hold.
var errFailoverWatermarkTooLarge = errors.New("the promotion watermark is too large for the failover watermark ConfigMap")

// errFailoverWatermarkConflict says a ConfigMap of the watermark's name
// exists and is not the group's copy of that set: another object took the
// name, and the operator neither adopts nor replaces it.
var errFailoverWatermarkConflict = errors.New("a ConfigMap with the failover watermark's name exists and does not hold it")

// errFailoverGroupReplaced says the group an operation was started for is
// not the object of that name any more: it was deleted and created again
// (another UID). Nothing of the old incarnation is written to the new one.
var errFailoverGroupReplaced = errors.New("the failover group was deleted and created again")

// failoverWatermarkRef is a parsed PromotionGtidExecutedRefAnnotation.
type failoverWatermarkRef struct {
	SHA256  string // lower-case hex of the GTID set's bytes
	Bytes   int    // length of the GTID set
	Binding string // failoverWatermarkBinding of the event
}

// String is the annotation value.
func (r failoverWatermarkRef) String() string {
	return "sha256:" + r.SHA256 + " " + strconv.Itoa(r.Bytes) + " " + r.Binding
}

// newFailoverWatermarkRef is the reference of rec's watermark.
func newFailoverWatermarkRef(rec FailoverRecord) failoverWatermarkRef {
	sum := sha256.Sum256([]byte(rec.PromotionGtidExecuted))
	return failoverWatermarkRef{SHA256: hex.EncodeToString(sum[:]), Bytes: len(rec.PromotionGtidExecuted),
		Binding: failoverWatermarkBinding(rec.LastFailover, rec.LastFailoverTarget)}
}

// parseFailoverWatermarkRef parses a PromotionGtidExecutedRefAnnotation
// value.
func parseFailoverWatermarkRef(raw string) (failoverWatermarkRef, error) {
	bad := func() (failoverWatermarkRef, error) {
		return failoverWatermarkRef{}, fmt.Errorf("%s annotation %q is not `sha256:<hex> <bytes> <last-failover> <last-failover-target>`",
			v1beta1.PromotionGtidExecutedRefAnnotation, raw)
	}
	digest, rest, ok := strings.Cut(raw, " ")
	if !ok {
		return bad()
	}
	size, binding, ok := strings.Cut(rest, " ")
	if !ok || binding == "" {
		return bad()
	}
	sum, ok := strings.CutPrefix(digest, "sha256:")
	if !ok || len(sum) != sha256.Size*2 || strings.ToLower(sum) != sum {
		return bad()
	}
	if _, err := hex.DecodeString(sum); err != nil {
		return bad()
	}
	n, err := strconv.Atoi(size)
	if err != nil || n <= 0 || n > maxFailoverWatermarkBytes {
		return bad()
	}
	return failoverWatermarkRef{SHA256: sum, Bytes: n, Binding: binding}, nil
}

// failoverWatermarkRefFromAnnotations returns the reference the
// annotations carry for the failover event they record: ok=false when
// there is none, when it names another event (a writer that knows only the
// other keys advanced them), or when the record carries its watermark
// inline. A malformed reference is an error: treating it as no watermark
// would let an older one stand in for it.
func failoverWatermarkRefFromAnnotations(annotations map[string]string) (failoverWatermarkRef, bool, error) {
	raw, ok := annotations[v1beta1.PromotionGtidExecutedRefAnnotation]
	if !ok {
		return failoverWatermarkRef{}, false, nil
	}
	ref, err := parseFailoverWatermarkRef(raw)
	if err != nil {
		return failoverWatermarkRef{}, false, err
	}
	at, err := time.Parse(time.RFC3339Nano, annotations[v1beta1.LastFailoverAnnotation])
	if err != nil {
		return failoverWatermarkRef{}, false, nil
	}
	binding := failoverWatermarkBinding(at.UTC().Truncate(time.Second), annotations[v1beta1.LastFailoverTargetAnnotation])
	if ref.Binding != binding {
		return failoverWatermarkRef{}, false, nil
	}
	if annotations[v1beta1.PromotionGtidExecutedForAnnotation] == binding && annotations[v1beta1.PromotionGtidExecutedAnnotation] != "" {
		return failoverWatermarkRef{}, false, nil
	}
	return ref, true, nil
}

// failoverWatermarkObjectName is the name of the ConfigMap that holds the
// watermark with digest sum for the incarnation uid of the group named
// group: the group's name, then the first failoverWatermarkNameDigits hex
// digits of SHA-256("<uid>/<sum>"). The UID is part of it so a group
// created again under the name of a deleted one never meets its
// predecessor's objects, which the garbage collector may not have removed
// yet: it stores the same set under another name. A group name too long to
// prefix it is cut, and the digest still tells the objects apart.
func failoverWatermarkObjectName(group string, uid types.UID, sum string) string {
	const suffix = "-failover-watermark-"
	id := sha256.Sum256([]byte(string(uid) + "/" + sum))
	short := hex.EncodeToString(id[:])[:failoverWatermarkNameDigits]
	const maxName = 253
	if over := len(group) + len(suffix) + len(short) - maxName; over > 0 {
		group = strings.TrimRight(group[:len(group)-over], "-.")
	}
	return group + suffix + short
}

// failoverWatermarkNameDigits is how many hex digits of the name digest a
// watermark ConfigMap's name carries.
const failoverWatermarkNameDigits = 24

// compressFailoverWatermark is the ConfigMap payload of a GTID set: gzip
// without a name or time, so one set always gives the same bytes.
func compressFailoverWatermark(set string) ([]byte, error) {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write([]byte(set)); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	if buf.Len() > maxFailoverWatermarkObjectBytes {
		return nil, fmt.Errorf("%w: %d bytes compressed, at most %d", errFailoverWatermarkTooLarge, buf.Len(), maxFailoverWatermarkObjectBytes)
	}
	return buf.Bytes(), nil
}

// failoverWatermarkStorable reports whether set has a durable out-of-band
// copy available: inline in the annotation, or in the watermark ConfigMap.
func failoverWatermarkStorable(set string) bool {
	if len(set) <= maxPromotionGtidAnnotationBytes {
		return true
	}
	_, err := compressFailoverWatermark(set)
	return err == nil
}

// failoverWatermarkFromObject returns the GTID set cm holds when it is the
// one ref names for the incarnation uid of the group: an immutable
// ConfigMap, labelled as a failover watermark, whose controller is that
// incarnation, holding a set of the reference's length and SHA-256. Every
// read proves all of it: a name is no proof (anyone who may create
// ConfigMaps can take it), and an object that is not immutable, or that
// the group does not control, is one something else may rewrite or the
// garbage collector may not keep for the group's lifetime.
func failoverWatermarkFromObject(cm *corev1.ConfigMap, uid types.UID, ref failoverWatermarkRef) (string, error) {
	bad := func(format string, args ...any) (string, error) {
		return "", fmt.Errorf("%w: ConfigMap %s/%s %s", errFailoverWatermarkUnavailable, cm.Namespace, cm.Name, fmt.Sprintf(format, args...))
	}
	if uid == "" {
		return bad("cannot be proved the group's: the group has no UID")
	}
	if !controlledByGroup(cm, uid) {
		return bad("is not controlled by the group (uid %s)", uid)
	}
	if cm.Labels[v1beta1.ResourceLabel] != failoverWatermarkResource || cm.Labels[v1beta1.FailoverGroupUIDLabel] != string(uid) {
		return bad("is not labelled as a failover watermark of the group (uid %s)", uid)
	}
	if cm.Immutable == nil || !*cm.Immutable {
		return bad("is not immutable")
	}
	zr, err := gzip.NewReader(bytes.NewReader(cm.BinaryData[failoverWatermarkDataKey]))
	if err != nil {
		return bad("%v", err)
	}
	set, err := io.ReadAll(io.LimitReader(zr, maxFailoverWatermarkBytes+1))
	if err != nil {
		return bad("%v", err)
	}
	sum := sha256.Sum256(set)
	if len(set) != ref.Bytes || hex.EncodeToString(sum[:]) != ref.SHA256 {
		return bad("holds %d bytes with SHA-256 %s, the reference names %d bytes with %s",
			len(set), hex.EncodeToString(sum[:]), ref.Bytes, ref.SHA256)
	}
	return string(set), nil
}

// controlledByGroup reports whether obj's controller owner reference is
// the MysqlFailoverGroup incarnation uid.
func controlledByGroup(obj metav1.Object, uid types.UID) bool {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.UID != uid || owner.Kind != "MysqlFailoverGroup" {
		return false
	}
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	return err == nil && gv.Group == v1beta1.GroupVersion.Group
}

// failoverWatermarkStore reads and writes failover watermark ConfigMaps.
// It keeps nothing between calls: every Get is a read of the API server
// through the uncached reader, proved against the reference, so a result
// is evidence that the object held the set when it was read. (A process
// cache would answer for an object deleted since.)
type failoverWatermarkStore struct {
	client client.Client
	reader client.Reader // uncached
}

// newFailoverWatermarkStore returns the store over c; reader must be
// uncached (nil: c).
func newFailoverWatermarkStore(c client.Client, reader client.Reader) *failoverWatermarkStore {
	if reader == nil {
		reader = c
	}
	return &failoverWatermarkStore{client: c, reader: reader}
}

// Put makes rec's watermark durable for fg and returns its reference. The
// ConfigMap is created when it does not exist; one that exists must be the
// group's copy of the same set, read back uncached and proved
// (failoverWatermarkFromObject), else Put fails with
// errFailoverWatermarkConflict. errFailoverWatermarkTooLarge: the set does
// not fit. Any other error is the API server's and worth retrying. fg must
// be the object the caller read (its UID owns and names the ConfigMap).
func (s *failoverWatermarkStore) Put(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, rec FailoverRecord) (failoverWatermarkRef, error) {
	ref := newFailoverWatermarkRef(rec)
	payload, err := compressFailoverWatermark(rec.PromotionGtidExecuted)
	if err != nil {
		return failoverWatermarkRef{}, err
	}
	if fg.UID == "" {
		return failoverWatermarkRef{}, fmt.Errorf("failover watermark of %s/%s: the group has no UID to own the ConfigMap", fg.Namespace, fg.Name)
	}
	controller, blockDeletion := true, true
	immutable := true
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: fg.Namespace,
			Name:      failoverWatermarkObjectName(fg.Name, fg.UID, ref.SHA256),
			Labels:    failoverWatermarkLabels(fg),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.GroupVersion.String(), Kind: "MysqlFailoverGroup", Name: fg.Name, UID: fg.UID,
				Controller: &controller, BlockOwnerDeletion: &blockDeletion,
			}},
		},
		Immutable:  &immutable,
		BinaryData: map[string][]byte{failoverWatermarkDataKey: payload},
		Data: map[string]string{failoverWatermarkForKey: ref.Binding, failoverWatermarkSHAKey: ref.SHA256,
			failoverWatermarkBytesKey: strconv.Itoa(ref.Bytes)},
	}
	err = s.client.Create(ctx, cm)
	if err == nil {
		return ref, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return failoverWatermarkRef{}, fmt.Errorf("create failover watermark ConfigMap %s/%s: %w", cm.Namespace, cm.Name, err)
	}
	// The same set was stored before (a retried write, or the same set
	// recorded for another event): prove it rather than trust the name.
	if _, err := s.Get(ctx, fg, ref); err != nil {
		if errors.Is(err, errFailoverWatermarkUnavailable) {
			return failoverWatermarkRef{}, fmt.Errorf("%w: %s/%s: %v", errFailoverWatermarkConflict, cm.Namespace, cm.Name, err)
		}
		return failoverWatermarkRef{}, fmt.Errorf("failover watermark ConfigMap %s/%s exists and could not be read: %w", cm.Namespace, cm.Name, err)
	}
	return ref, nil
}

// failoverWatermarkLabels are the labels of fg's watermark ConfigMaps.
func failoverWatermarkLabels(fg *v1beta1.MysqlFailoverGroup) map[string]string {
	labels := map[string]string{
		v1beta1.ResourceLabel:         failoverWatermarkResource,
		v1beta1.FailoverGroupUIDLabel: string(fg.UID),
	}
	if len(fg.Name) <= 63 {
		labels[v1beta1.FailoverGroupLabel] = fg.Name
	}
	return labels
}

// Get returns the GTID set ref names for fg, read uncached on every call
// and proved against the reference and fg's UID.
// errFailoverWatermarkUnavailable (wrapped): the object is missing or is
// not the one named; any other error is the API server's and worth
// retrying.
func (s *failoverWatermarkStore) Get(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, ref failoverWatermarkRef) (string, error) {
	var cm corev1.ConfigMap
	key := types.NamespacedName{Namespace: fg.Namespace, Name: failoverWatermarkObjectName(fg.Name, fg.UID, ref.SHA256)}
	if err := s.reader.Get(ctx, key, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("%w: ConfigMap %s not found", errFailoverWatermarkUnavailable, key)
		}
		return "", fmt.Errorf("read failover watermark ConfigMap %s: %w", key, err)
	}
	return failoverWatermarkFromObject(&cm, fg.UID, ref)
}

// Resolve returns fg with the watermark its annotations refer to placed
// inline, in a copy: every reader of the out-of-band record
// (FailoverRecordFromAnnotations, EffectiveFailoverRecord) then sees the
// record with its watermark. fg itself is returned when its annotations
// carry no reference for the event they record. With an error the result
// is fg unchanged: errFailoverWatermarkUnavailable (wrapped) when the
// reference cannot be honoured, else a transient read error.
func (s *failoverWatermarkStore) Resolve(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.MysqlFailoverGroup, error) {
	if fg == nil {
		return nil, nil
	}
	ref, ok, err := failoverWatermarkRefFromAnnotations(fg.GetAnnotations())
	if err != nil {
		return fg, fmt.Errorf("%w: %v", errFailoverWatermarkUnavailable, err)
	}
	if !ok {
		return fg, nil
	}
	set, err := s.Get(ctx, fg, ref)
	if err != nil {
		return fg, err
	}
	return withInlineFailoverWatermark(fg, ref, set), nil
}

// withInlineFailoverWatermark is a copy of fg whose annotations carry set
// inline, bound to ref's event.
func withInlineFailoverWatermark(fg *v1beta1.MysqlFailoverGroup, ref failoverWatermarkRef, set string) *v1beta1.MysqlFailoverGroup {
	view := fg.DeepCopy()
	ann := view.GetAnnotations()
	ann[v1beta1.PromotionGtidExecutedAnnotation] = set
	ann[v1beta1.PromotionGtidExecutedForAnnotation] = ref.Binding
	view.SetAnnotations(ann)
	return view
}

// ResolveFailoverWatermark returns fg with the promotion watermark its
// out-of-band record names by reference (PromotionGtidExecutedRefAnnotation)
// placed inline, in a copy, so FailoverRecordFromAnnotations and
// EffectiveFailoverRecord give the record with its watermark; fg itself
// when its annotations name none for the event they record. reader should
// be uncached (nil: c). With an error the result is fg unchanged:
// IsFailoverWatermarkUnavailable says whether the ConfigMap is missing or
// does not match the reference, as opposed to a read the API server failed.
func ResolveFailoverWatermark(ctx context.Context, c client.Client, reader client.Reader, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.MysqlFailoverGroup, error) {
	return newFailoverWatermarkStore(c, reader).Resolve(ctx, fg)
}

// IsFailoverWatermarkUnavailable reports whether err, from
// ResolveFailoverWatermark, says the watermark ConfigMap a reference names
// is missing or does not hold the set the reference names.
func IsFailoverWatermarkUnavailable(err error) bool {
	return errors.Is(err, errFailoverWatermarkUnavailable)
}

// FailoverWatermarkConfigMapName is the name of the ConfigMap that holds
// the promotion watermark fg's annotations name by reference for the
// failover event they record; ok=false when they name none. The name
// follows from fg's name and UID and the set's digest.
func FailoverWatermarkConfigMapName(fg *v1beta1.MysqlFailoverGroup) (name string, ok bool) {
	ref, ok, err := failoverWatermarkRefFromAnnotations(fg.GetAnnotations())
	if err != nil || !ok {
		return "", false
	}
	return failoverWatermarkObjectName(fg.Name, fg.UID, ref.SHA256), true
}
