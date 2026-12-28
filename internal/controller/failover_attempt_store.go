package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

// The emergency promotion's attempt marker: the clears are sent only after
// a marker in phase `prepared` is durable in at least one of two stores, so
// a promotion whose answer and confirmation were both lost is found by the
// next poll, by a restarted operator or by another leader, and resolved
// (emergency_attempt.go) before anything else decides about the group. A
// marker in phase `intent` proves that no clear was sent.
//
// The two stores are the group's own annotation (EmergencyPromotionAttemptAnnotation)
// and a ConfigMap the group controls: a different resource, RBAC rule and
// admission chain, so one being denied does not hold the promotion. Nothing
// goes to status: a status outage (scenario 32) must not hold an emergency
// failover.

// AttemptPhase is an attempt marker's phase.
type AttemptPhase string

const (
	// AttemptPhaseIntent: the marker was written before STOP REPLICA; no
	// clear was sent.
	AttemptPhaseIntent AttemptPhase = "intent"
	// AttemptPhasePrepared: the marker holds the candidate's session and
	// watermark; the clears may have been sent.
	AttemptPhasePrepared AttemptPhase = "prepared"
	// AttemptPhaseRetired: a resolution proved the prepared attempt did not
	// land (Outcome notLanded) or sent no clear (notSent), and wrote that
	// down before it released anything the attempt held. A later process
	// ends it as such and only removes the marker: it never resolves it
	// again from the candidate's GTID set, which replication may have moved
	// past the watermark since.
	AttemptPhaseRetired AttemptPhase = "retired"
)

// AttemptStoreKind names one of the two attempt stores.
type AttemptStoreKind string

const (
	// AttemptStoreAnnotation is the group's EmergencyPromotionAttemptAnnotation.
	AttemptStoreAnnotation AttemptStoreKind = "annotation"
	// AttemptStoreConfigMap is the group's attempt ConfigMap.
	AttemptStoreConfigMap AttemptStoreKind = "configMap"
)

// attemptStoreKinds are the stores in the order they are tried.
var attemptStoreKinds = []AttemptStoreKind{AttemptStoreAnnotation, AttemptStoreConfigMap}

const (
	// emergencyAttemptVersion is the marker's schema version.
	emergencyAttemptVersion = 1
	// emergencyAttemptResource is the ResourceLabel value of the attempt
	// ConfigMap.
	emergencyAttemptResource = "emergency-attempt"
	// emergencyAttemptDataKey is the attempt ConfigMap's data key.
	emergencyAttemptDataKey = "attempt.json"
	// attemptWriteBound bounds the wait for each phase's marker write,
	// from the write's start. The relay-log drain (phase 1) and the binary
	// log rotation (phase 2) usually hide it.
	attemptWriteBound = 2 * time.Second
	// attemptClearBudget is how long the clears may take after the
	// leadership check: the check requires now+attemptClearBudget to fall
	// before heldSince+RenewDeadline.
	attemptClearBudget = 2 * time.Second
)

// EmergencyAttempt is the attempt marker, stored as JSON.
type EmergencyAttempt struct {
	V     int          `json:"v"`
	ID    string       `json:"id"`
	Phase AttemptPhase `json:"phase"`
	// GroupUID is the incarnation of the group the attempt was made for.
	GroupUID string `json:"groupUID"`
	// PriorSequence and PriorEvent are the failover record the attempt
	// was made against: a record numbered above it names a later event.
	PriorSequence int64             `json:"priorSequence"`
	PriorEvent    AttemptPriorEvent `json:"priorEvent"`
	Candidate     AttemptCandidate  `json:"candidate"`
	// AttemptAt is the attempt's time: the event time the failover is
	// recorded with (so a commit retried after a crash is the same event)
	// and where the cooldown counts from while it is unresolved.
	AttemptAt time.Time `json:"attemptAt"`
	// Members are the old primaries the gate proved.
	Members []string `json:"members,omitempty"`
	// LegacyPaths are the members proven on the legacy path, with the
	// path (noteLegacyGrant).
	LegacyPaths map[string]string `json:"legacyPaths,omitempty"`
	// CandidateWasWritable: the candidate was writable already (a
	// split-brain winner); the promotion grants no writes.
	CandidateWasWritable bool `json:"candidateWasWritable,omitempty"`
	// Watermark is the candidate's GTID_EXECUTED after RESET REPLICA ALL
	// and before the clears (phase prepared), when WatermarkKnown. A set
	// above 64 KiB is stored in the failover watermark ConfigMap and named
	// by WatermarkRef instead.
	//
	// WatermarkKnown is encoded in every intent and prepared marker, true
	// or false (no omitempty), and never in a retired one: the bytes it
	// takes are what make a retired marker smaller than the prepared one
	// it replaces (retiredAttemptJSON). Keep it so.
	Watermark      string `json:"watermark,omitempty"`
	WatermarkRef   string `json:"watermarkRef,omitempty"`
	WatermarkKnown bool   `json:"watermarkKnown"`
	// LeaderIdentity is the operator process that made the attempt, for
	// a person reading the marker.
	LeaderIdentity string `json:"leaderIdentity,omitempty"`
	// Outcome is a retired marker's outcome (notLanded or notSent).
	Outcome AttemptOutcome `json:"outcome,omitempty"`
	// Supersedable is set on a prepared marker once a resolution reached
	// the candidate under the attempt's server_uuid, found the attempt's
	// session ended and the server read-only, and only its data leaves the
	// outcome open (emergency_attempt.go, trackedAttempt.supersedable). A
	// restarted operator or a new leader restores it, so it does not
	// publish the demotion of the old primary the re-assert lifted beside
	// such a candidate before its first resolution. It is cleared when a
	// resolution finds evidence against it.
	Supersedable bool `json:"supersedable,omitempty"`
	// CandidateEnded is set on a prepared marker once the candidate's pod
	// (Candidate.Hostname) is proven to have ended (last_writer.go): its
	// mysqld stopped and cannot start again, so its session is over and no
	// clear of the attempt can apply. A pod that is heard again clears it.
	CandidateEnded bool `json:"candidateEnded,omitempty"`
}

// AttemptPriorEvent is the failover record an attempt was made against.
type AttemptPriorEvent struct {
	Time   time.Time `json:"time,omitzero"`
	Target string    `json:"target,omitempty"`
}

// AttemptCandidate identifies the candidate and the session that sent the
// clears: the server (ServerUUID), its incarnation (BootTime, Unix
// seconds; 0 unknown) and the session (ConnID; 0 unknown).
type AttemptCandidate struct {
	Site        string `json:"site"`
	DecisionPod string `json:"decisionPod,omitempty"`
	Hostname    string `json:"hostname,omitempty"`
	ServerUUID  string `json:"serverUUID,omitempty"`
	BootTime    int64  `json:"bootTime,omitempty"`
	ConnID      uint64 `json:"connID,omitempty"`
}

// retired returns the attempt's retired marker with outcome: a tombstone
// that keeps what the list rules and the removals use (its id, the
// candidate's site and the group's incarnation; PriorSequence, AttemptAt
// and the phase, which order states and markers in ApplyAttemptWrite,
// ApplyAttemptDelete and newerAttempt; and the prior event and the leader
// for a person reading it), and drops the rest: the watermark and its
// reference, the candidate's server, boot and session, the members and
// their legacy paths, and the flags. Nothing reads them once an attempt is
// retired: a later process ends it as such and only removes the marker.
//
// It is encoded in fewer bytes than the prepared marker it replaces
// (TestRetiredMarkerNeverOutgrowsThePreparedOne): every field it keeps is
// the prepared marker's, as encoded there; its phase is one byte shorter;
// and the `,"watermarkKnown":true|false` the prepared marker always carries
// (22 or 23 bytes) is left out (retiredAttemptJSON), which leaves room for
// `,"outcome":"<outcome>"` with any outcome of up to 10 bytes (every
// AttemptOutcome is). So a store that took the prepared marker takes its
// retirement, whatever else it holds: a retirement refused for its size
// would hold the group until a person removed the marker.
func (a EmergencyAttempt) retired(outcome AttemptOutcome) EmergencyAttempt {
	return EmergencyAttempt{
		V: a.V, ID: a.ID, Phase: AttemptPhaseRetired, GroupUID: a.GroupUID,
		PriorSequence: a.PriorSequence, PriorEvent: a.PriorEvent,
		Candidate: AttemptCandidate{Site: a.Candidate.Site}, AttemptAt: a.AttemptAt,
		LeaderIdentity: a.LeaderIdentity, Outcome: outcome,
	}
}

// retiredAttemptJSON is the stored form of a retired marker
// (EmergencyAttempt.retired): the marker's fields without watermarkKnown.
// DecodeEmergencyAttempts reads it into an EmergencyAttempt.
type retiredAttemptJSON struct {
	V              int                    `json:"v"`
	ID             string                 `json:"id"`
	Phase          AttemptPhase           `json:"phase"`
	GroupUID       string                 `json:"groupUID"`
	PriorSequence  int64                  `json:"priorSequence"`
	PriorEvent     AttemptPriorEvent      `json:"priorEvent"`
	Candidate      retiredAttemptSiteJSON `json:"candidate"`
	AttemptAt      time.Time              `json:"attemptAt"`
	LeaderIdentity string                 `json:"leaderIdentity,omitempty"`
	Outcome        AttemptOutcome         `json:"outcome,omitempty"`
}

// retiredAttemptSiteJSON is a retired marker's candidate: its site.
type retiredAttemptSiteJSON struct {
	Site string `json:"site"`
}

// event is the failover record the attempt becomes when it landed.
func (a EmergencyAttempt) event() FailoverRecord {
	return FailoverRecord{LastFailover: a.AttemptAt.UTC().Truncate(time.Second), LastFailoverTarget: a.Candidate.Site}
}

// newerAttempt reports whether a is newer than b, by (priorSequence,
// attemptAt, id).
func newerAttempt(a, b EmergencyAttempt) bool {
	if a.PriorSequence != b.PriorSequence {
		return a.PriorSequence > b.PriorSequence
	}
	if !a.AttemptAt.Equal(b.AttemptAt) {
		return a.AttemptAt.After(b.AttemptAt)
	}
	return a.ID > b.ID
}

// maxStoredAttempts bounds the markers one store holds. Markers of
// phase prepared that are not resolved are never dropped to make room;
// intent markers are, oldest first.
const maxStoredAttempts = 4

// errAttemptStoreFull says a store holds maxStoredAttempts unresolved
// prepared markers already.
var errAttemptStoreFull = errors.New("the attempt store holds the maximum number of unresolved markers")

// EncodeEmergencyAttempts is the stored form of a store's markers: a JSON
// array of versioned markers. Exported for the deterministic simulator's
// store model, which keeps its markers through the same functions as the
// production stores.
//
// A retired marker is stored as its tombstone (EmergencyAttempt.retired),
// whatever else the value passed holds, so it never outgrows the prepared
// marker it replaces.
func EncodeEmergencyAttempts(as []EmergencyAttempt) (string, error) {
	out := make([]any, len(as))
	for i, a := range as {
		if a.ID == "" || a.Candidate.Site == "" {
			return "", errors.New("emergency attempt marker without an id or candidate")
		}
		a.V = emergencyAttemptVersion
		if a.Phase == AttemptPhaseRetired {
			r := a.retired(a.Outcome)
			out[i] = retiredAttemptJSON{
				V: r.V, ID: r.ID, Phase: r.Phase, GroupUID: r.GroupUID, PriorSequence: r.PriorSequence, PriorEvent: r.PriorEvent,
				Candidate: retiredAttemptSiteJSON{Site: r.Candidate.Site}, AttemptAt: r.AttemptAt,
				LeaderIdentity: r.LeaderIdentity, Outcome: r.Outcome,
			}
			continue
		}
		out[i] = a
	}
	b, err := json.Marshal(out)
	if err != nil {
		return "", fmt.Errorf("encode emergency attempt markers: %w", err)
	}
	return string(b), nil
}

// DecodeEmergencyAttempts parses a store's markers ("" holds none). A
// marker of another schema version, or without an id, candidate or known
// phase, makes the whole value an error: it proves nothing, and a writer
// must not drop it by rewriting the list.
func DecodeEmergencyAttempts(raw string) ([]EmergencyAttempt, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var as []EmergencyAttempt
	if err := json.Unmarshal([]byte(raw), &as); err != nil {
		return nil, fmt.Errorf("parse emergency attempt markers: %w", err)
	}
	for _, a := range as {
		if a.V != emergencyAttemptVersion {
			return nil, fmt.Errorf("emergency attempt marker has schema version %d, this operator reads %d", a.V, emergencyAttemptVersion)
		}
		if a.ID == "" || a.Candidate.Site == "" {
			return nil, errors.New("emergency attempt marker has no id or candidate")
		}
		switch a.Phase {
		case AttemptPhaseIntent, AttemptPhasePrepared, AttemptPhaseRetired:
		default:
			return nil, fmt.Errorf("emergency attempt marker has unknown phase %q", a.Phase)
		}
	}
	return as, nil
}

// attemptPhaseRank orders the phases: intent, prepared, retired.
func attemptPhaseRank(p AttemptPhase) int {
	switch p {
	case AttemptPhasePrepared:
		return 1
	case AttemptPhaseRetired:
		return 2
	}
	return 0
}

// attemptStateNewer reports whether a is a later state of the same attempt
// than b: a later phase, or the same phase written later. One attempt id
// is one promotion session (newEmergencyAttempt never reuses an id once
// its phase-2 write started), so its stored state only moves forward:
// intent, then prepared, then retired.
func attemptStateNewer(a, b EmergencyAttempt) bool {
	if ra, rb := attemptPhaseRank(a.Phase), attemptPhaseRank(b.Phase); ra != rb {
		return ra > rb
	}
	return a.AttemptAt.After(b.AttemptAt)
}

// AttemptsBeside reads the markers the other store holds, for a write's
// capacity eviction (ApplyAttemptWrite). nil: no other store holds any.
type AttemptsBeside func() ([]EmergencyAttempt, error)

// ApplyAttemptWrite returns as after a write of a: a in place of the marker
// of its id, or added. The stored state of an attempt only moves forward
// (attemptStateNewer): a write that lands after a later state of its id (a
// phase-1 write that stalled and lands, or is retried on a conflict, after
// the phase-2 write) leaves the list as it is. Intent and retired markers
// of other ids (neither names a possible writer) are dropped, oldest first,
// to stay within maxStoredAttempts; a prepared marker is never dropped
// (errAttemptStoreFull), and neither is a retired one while the other store
// (beside) may still hold a lower state of its id: that retired copy is
// then the only record that the prepared one there did not land, and a
// later process that found the prepared copy alone would resolve it again
// from a GTID set replication may have moved past the watermark. beside is
// read once, and only when a retired marker is the one to drop; a read that
// fails protects every retired marker. It is the one list rule of every
// store: the production stores apply it in their read-modify-write (on
// every conflict retry, to what they read again), and the simulator's model
// applies it too.
func ApplyAttemptWrite(as []EmergencyAttempt, a EmergencyAttempt, beside AttemptsBeside) ([]EmergencyAttempt, error) {
	for _, o := range as {
		if o.ID == a.ID && attemptStateNewer(o, a) {
			return as, nil
		}
	}
	out := make([]EmergencyAttempt, 0, len(as)+1)
	for _, o := range as {
		if o.ID != a.ID {
			out = append(out, o)
		}
	}
	out = append(out, a)
	var others []EmergencyAttempt
	othersRead, othersUnknown := false, false
	lowerBeside := func(o EmergencyAttempt) bool {
		if beside == nil {
			return false
		}
		if !othersRead {
			othersRead = true
			var err error
			if others, err = beside(); err != nil {
				othersUnknown = true
			}
		}
		if othersUnknown {
			return true
		}
		for _, x := range others {
			if x.ID == o.ID && attemptPhaseRank(x.Phase) < attemptPhaseRank(o.Phase) {
				return true
			}
		}
		return false
	}
	for len(out) > maxStoredAttempts {
		drop := -1
		for i, o := range out {
			if o.ID == a.ID || o.Phase == AttemptPhasePrepared {
				continue
			}
			if o.Phase == AttemptPhaseRetired && lowerBeside(o) {
				continue
			}
			if drop < 0 || newerAttempt(out[drop], o) {
				drop = i
			}
		}
		if drop < 0 {
			return nil, errAttemptStoreFull
		}
		out = append(out[:drop], out[drop+1:]...)
	}
	return out, nil
}

// ApplyAttemptDelete returns as without the marker of a's id, and whether
// it removed one. The delete is conditioned on the state it was issued
// for: a stored marker of the id in a later state than a (a write of the
// attempt that landed after the decision to delete it) is kept, since it
// may be the only record of clears sent after that decision.
func ApplyAttemptDelete(as []EmergencyAttempt, a EmergencyAttempt) ([]EmergencyAttempt, bool) {
	out := make([]EmergencyAttempt, 0, len(as))
	found := false
	for _, o := range as {
		if o.ID == a.ID && !attemptStateNewer(o, a) {
			found = true
			continue
		}
		out = append(out, o)
	}
	return out, found
}

// withoutAttempt returns as without the marker id whatever its state, and
// whether it held it: the record write of a committed attempt (whose
// marker is then stale in any state).
func withoutAttempt(as []EmergencyAttempt, id string) ([]EmergencyAttempt, bool) {
	out := make([]EmergencyAttempt, 0, len(as))
	found := false
	for _, o := range as {
		if o.ID == id {
			found = true
			continue
		}
		out = append(out, o)
	}
	return out, found
}

// emergencyAttemptID derives an attempt id. It is deterministic for its
// inputs (the simulator's fake clock gives reproducible ids); the leader
// identity and the time make it unique in production.
func emergencyAttemptID(leader, candidate string, at time.Time, seq uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d|%d", leader, candidate, at.UnixNano(), seq)))
	return hex.EncodeToString(sum[:])[:16]
}

// AttemptStore holds attempt markers in one or both stores. Every read is
// uncached. Implemented in production by apiAttemptStore and in the
// deterministic simulator by a model whose two stores fail independently.
type AttemptStore interface {
	// WriteAttempt makes a durable in the store kind, in place of the
	// marker with its id or beside the others (ApplyAttemptWrite), as a
	// create or an update conditioned on what it read. It returns nil
	// only once the store acknowledged the write.
	WriteAttempt(ctx context.Context, kind AttemptStoreKind, a EmergencyAttempt) error
	// ReadAttempts returns the markers the store kind holds.
	ReadAttempts(ctx context.Context, kind AttemptStoreKind) ([]EmergencyAttempt, error)
	// DeleteAttempt removes the marker of a's id from the store kind
	// unless the store holds a later state of it (ApplyAttemptDelete),
	// conditioned on what it read; the others stay. A store without it
	// is left alone and nil is returned.
	DeleteAttempt(ctx context.Context, kind AttemptStoreKind, a EmergencyAttempt) error
}

// attemptWatermarkStore is the optional part of an AttemptStore that keeps
// a watermark too large for the marker (above 64 KiB) in the failover
// watermark ConfigMap (failover_watermark_store.go).
type attemptWatermarkStore interface {
	// putAttemptWatermark stores a.Watermark and returns its reference.
	putAttemptWatermark(ctx context.Context, a EmergencyAttempt) (string, error)
	// getAttemptWatermark reads the set a.WatermarkRef names.
	getAttemptWatermark(ctx context.Context, a EmergencyAttempt) (string, error)
}

// errAttemptStoreNotAdmitted says the API server accepted a marker write
// but the object it admitted does not hold the marker as written (a
// mutating admission policy removed or rewrote it): the write is no
// durable marker, and the other store is tried.
var errAttemptStoreNotAdmitted = errors.New("the API server admitted the write without the emergency attempt marker as written")

// admittedAs checks that the admitted value of a marker store (what) is
// want, the value the write sent.
func admittedAs(what, got, want string) error {
	if got == want {
		return nil
	}
	if want == "" {
		return fmt.Errorf("%w: %s still holds markers after their removal", errAttemptStoreNotAdmitted, what)
	}
	return fmt.Errorf("%w: %s holds %d bytes, not the %d written", errAttemptStoreNotAdmitted, what, len(got), len(want))
}

// errAttemptStoreConflict says the attempt ConfigMap's name is taken by an
// object the group does not control.
var errAttemptStoreConflict = errors.New("a ConfigMap with the emergency attempt's name exists and is not the group's")

// errAttemptStoreTerminating says the attempt ConfigMap is being deleted
// (it has a deletionTimestamp and waits for its finalizers): a marker
// written there would go with it, so no write that adds or advances a
// marker is sent to it. Removals still are.
var errAttemptStoreTerminating = errors.New("the emergency attempt ConfigMap is being deleted")

// failoverAttemptObjectName is the name of the attempt ConfigMap of the
// incarnation uid of the group named group: the group's name, then the
// first failoverWatermarkNameDigits hex digits of SHA-256("<uid>/emergency-attempt").
func failoverAttemptObjectName(group string, uid types.UID) string {
	const suffix = "-emergency-attempt-"
	id := sha256.Sum256([]byte(string(uid) + "/" + emergencyAttemptResource))
	short := hex.EncodeToString(id[:])[:failoverWatermarkNameDigits]
	const maxName = 253
	if over := len(group) + len(suffix) + len(short) - maxName; over > 0 {
		group = strings.TrimRight(group[:len(group)-over], "-.")
	}
	return group + suffix + short
}

// apiAttemptStore is the production AttemptStore over the API server.
type apiAttemptStore struct {
	client client.Client
	reader client.Reader // uncached
	nn     types.NamespacedName
	uid    types.UID
	// watermarks keeps an oversized watermark.
	watermarks *failoverWatermarkStore
}

// NewAPIAttemptStore returns the attempt store of the incarnation uid of the
// group nn: its annotation and its attempt ConfigMap. reader must be
// uncached (nil: c).
func NewAPIAttemptStore(c client.Client, reader client.Reader, nn types.NamespacedName, uid types.UID) AttemptStore {
	if reader == nil {
		reader = c
	}
	return &apiAttemptStore{client: c, reader: reader, nn: nn, uid: uid, watermarks: newFailoverWatermarkStore(c, reader)}
}

// readGroup reads the group uncached and refuses another incarnation.
func (s *apiAttemptStore) readGroup(ctx context.Context) (*v1beta1.MysqlFailoverGroup, error) {
	var fg v1beta1.MysqlFailoverGroup
	if err := s.reader.Get(ctx, s.nn, &fg); err != nil {
		return nil, err
	}
	if s.uid != "" && fg.UID != s.uid {
		return nil, fmt.Errorf("%w: %s has UID %s, the attempt is of UID %s", errFailoverGroupReplaced, s.nn, fg.UID, s.uid)
	}
	return &fg, nil
}

func (s *apiAttemptStore) WriteAttempt(ctx context.Context, kind AttemptStoreKind, a EmergencyAttempt) error {
	beside := func() ([]EmergencyAttempt, error) { return s.ReadAttempts(ctx, otherAttemptStore(kind)) }
	return s.mutate(ctx, kind, false, func(as []EmergencyAttempt) ([]EmergencyAttempt, error) { return ApplyAttemptWrite(as, a, beside) })
}

// otherAttemptStore is the store beside kind.
func otherAttemptStore(kind AttemptStoreKind) AttemptStoreKind {
	if kind == AttemptStoreAnnotation {
		return AttemptStoreConfigMap
	}
	return AttemptStoreAnnotation
}

func (s *apiAttemptStore) DeleteAttempt(ctx context.Context, kind AttemptStoreKind, a EmergencyAttempt) error {
	return s.mutate(ctx, kind, true, func(as []EmergencyAttempt) ([]EmergencyAttempt, error) {
		out, found := ApplyAttemptDelete(as, a)
		if !found {
			return as, nil
		}
		return out, nil
	})
}

func (s *apiAttemptStore) ReadAttempts(ctx context.Context, kind AttemptStoreKind) ([]EmergencyAttempt, error) {
	switch kind {
	case AttemptStoreAnnotation:
		fg, err := s.readGroup(ctx)
		if err != nil {
			return nil, err
		}
		return DecodeEmergencyAttempts(fg.GetAnnotations()[v1beta1.EmergencyPromotionAttemptAnnotation])
	case AttemptStoreConfigMap:
		cm, err := s.readConfigMap(ctx)
		if err != nil || cm == nil {
			return nil, err
		}
		return DecodeEmergencyAttempts(cm.Data[emergencyAttemptDataKey])
	}
	return nil, fmt.Errorf("unknown attempt store %q", kind)
}

// mutate applies fn to the markers the store kind holds and writes the
// result when it differs, conditioned on what it read (a conflict re-reads
// and retries). An empty result removes the annotation or empties and
// deletes the ConfigMap. A value that does not parse is never rewritten:
// the write fails, so the other store is tried. removal says that fn only
// removes markers (DeleteAttempt), which a ConfigMap being deleted still
// takes.
func (s *apiAttemptStore) mutate(ctx context.Context, kind AttemptStoreKind, removal bool,
	fn func([]EmergencyAttempt) ([]EmergencyAttempt, error)) error {
	next := func(cur string) (string, bool, error) {
		as, err := DecodeEmergencyAttempts(cur)
		if err != nil {
			return "", false, err
		}
		out, err := fn(as)
		if err != nil {
			return "", false, err
		}
		if len(out) == 0 {
			return "", cur != "", nil
		}
		raw, err := EncodeEmergencyAttempts(out)
		if err != nil {
			return "", false, err
		}
		return raw, raw != cur, nil
	}
	switch kind {
	case AttemptStoreAnnotation:
		return s.patchAnnotation(ctx, next)
	case AttemptStoreConfigMap:
		return s.mutateConfigMap(ctx, removal, next)
	}
	return fmt.Errorf("unknown attempt store %q", kind)
}

// patchAnnotation sets the annotation to what next returns for its current
// value ("" absent; change=false: leave it), as a patch conditioned on the
// resourceVersion read, retried on a conflict. A next value "" deletes it.
func (s *apiAttemptStore) patchAnnotation(ctx context.Context, next func(cur string) (string, bool, error)) error {
	var lastErr error
	for attempt := 0; attempt < failoverStateConflictRetries; attempt++ {
		fg, err := s.readGroup(ctx)
		if err != nil {
			return err
		}
		val, change, err := next(fg.GetAnnotations()[v1beta1.EmergencyPromotionAttemptAnnotation])
		if err != nil {
			return fmt.Errorf("emergency attempt annotation of %s: %w", s.nn, err)
		}
		if !change {
			return nil
		}
		base := fg.DeepCopy()
		ann := make(map[string]string, len(fg.GetAnnotations())+1)
		for k, v := range fg.GetAnnotations() {
			ann[k] = v
		}
		if val == "" {
			delete(ann, v1beta1.EmergencyPromotionAttemptAnnotation)
		} else {
			ann[v1beta1.EmergencyPromotionAttemptAnnotation] = val
		}
		fg.SetAnnotations(ann)
		err = s.client.Patch(ctx, fg, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		if apierrors.IsConflict(err) {
			lastErr = err
			continue
		}
		if err != nil {
			return err
		}
		// The client decodes the object the API server admitted into fg: a
		// success is a durable marker only when that object holds it as
		// written.
		return admittedAs("the annotation of "+s.nn.String(), fg.GetAnnotations()[v1beta1.EmergencyPromotionAttemptAnnotation], val)
	}
	return fmt.Errorf("emergency attempt annotation kept conflicting: %w", lastErr)
}

// attemptConfigMapLabels are the attempt ConfigMap's labels.
func (s *apiAttemptStore) attemptConfigMapLabels() map[string]string {
	labels := map[string]string{
		v1beta1.ResourceLabel:         emergencyAttemptResource,
		v1beta1.FailoverGroupUIDLabel: string(s.uid),
	}
	if len(s.nn.Name) <= 63 {
		labels[v1beta1.FailoverGroupLabel] = s.nn.Name
	}
	return labels
}

// ours reports whether cm is the group's attempt ConfigMap.
func (s *apiAttemptStore) ours(cm *corev1.ConfigMap) bool {
	return controlledByGroup(cm, s.uid) && cm.Labels[v1beta1.ResourceLabel] == emergencyAttemptResource &&
		cm.Labels[v1beta1.FailoverGroupUIDLabel] == string(s.uid)
}

func (s *apiAttemptStore) configMapKey() types.NamespacedName {
	return types.NamespacedName{Namespace: s.nn.Namespace, Name: failoverAttemptObjectName(s.nn.Name, s.uid)}
}

// readConfigMap reads the attempt ConfigMap uncached: nil when there is
// none. One with the name that the group does not control is an error
// (errAttemptStoreConflict): it is neither read nor replaced. The group is
// read first, as by the annotation store: a store of a group that was
// deleted (and perhaps created again) holds no marker of the group that
// exists now, and must not report one durable (errFailoverGroupReplaced,
// or NotFound).
func (s *apiAttemptStore) readConfigMap(ctx context.Context) (*corev1.ConfigMap, error) {
	if _, err := s.readGroup(ctx); err != nil {
		return nil, err
	}
	key := s.configMapKey()
	var cm corev1.ConfigMap
	if err := s.reader.Get(ctx, key, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read emergency attempt ConfigMap %s: %w", key, err)
	}
	if !s.ours(&cm) {
		return nil, fmt.Errorf("%w: %s", errAttemptStoreConflict, key)
	}
	return &cm, nil
}

// mutateConfigMap is patchAnnotation for the attempt ConfigMap: a create,
// an update conditioned on the resourceVersion read, or, when no marker is
// left, an update that empties it followed by a delete conditioned on its
// UID and the emptied resourceVersion.
//
// The data goes before the object. A DELETE of a ConfigMap that has a
// finalizer (one a policy or another tool adds) only marks it for deletion,
// and it keeps its data until the finalizer is removed: a marker left in it
// would be read by a later process as a durable one, a prepared marker
// whose retired copy was removed meanwhile included. So markers are removed
// by an update conditioned on what was read, and the delete only ever
// removes an empty object. A ConfigMap that is being deleted
// (deletionTimestamp set) takes removals (removal: an update that removes
// markers, never a delete) and refuses every write that adds or advances a
// marker (errAttemptStoreTerminating): such a write would be acknowledged
// on an object about to go, and the other store is tried instead. An empty
// ConfigMap a removal finds is deleted.
func (s *apiAttemptStore) mutateConfigMap(ctx context.Context, removal bool, next func(cur string) (string, bool, error)) error {
	if s.uid == "" {
		return fmt.Errorf("emergency attempt ConfigMap of %s: the group has no UID to own it", s.nn)
	}
	key := s.configMapKey()
	var lastErr error
	for attempt := 0; attempt < failoverStateConflictRetries; attempt++ {
		cur, err := s.readConfigMap(ctx)
		if err != nil {
			return err
		}
		var raw string
		if cur != nil {
			raw = cur.Data[emergencyAttemptDataKey]
		}
		terminating := cur != nil && cur.DeletionTimestamp != nil
		if terminating && !removal {
			return fmt.Errorf("%w: %s (deletion requested at %s, finalizers %v)", errAttemptStoreTerminating, key,
				cur.DeletionTimestamp.UTC().Format(time.RFC3339), cur.Finalizers)
		}
		val, change, err := next(raw)
		if err != nil {
			return fmt.Errorf("emergency attempt ConfigMap %s: %w", key, err)
		}
		// An empty ConfigMap a removal finds (an earlier removal emptied it
		// and its delete failed) is deleted now.
		leftEmpty := removal && val == "" && cur != nil && !terminating
		if !change && !leftEmpty {
			return nil
		}
		admitted := cur
		switch {
		case cur == nil:
			controller, blockDeletion := true, true
			admitted = &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: key.Namespace,
					Name:      key.Name,
					Labels:    s.attemptConfigMapLabels(),
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: v1beta1.GroupVersion.String(), Kind: "MysqlFailoverGroup", Name: s.nn.Name, UID: s.uid,
						Controller: &controller, BlockOwnerDeletion: &blockDeletion,
					}},
				},
				Data: map[string]string{emergencyAttemptDataKey: val},
			}
			err = s.client.Create(ctx, admitted)
			if apierrors.IsAlreadyExists(err) {
				lastErr = err
				continue
			}
		case val == "":
			if raw != "" {
				cur.Data = map[string]string{}
				err = s.client.Update(ctx, cur) // conditioned on cur's resourceVersion
				if apierrors.IsConflict(err) {
					lastErr = err
					continue
				}
				if err != nil {
					return fmt.Errorf("empty emergency attempt ConfigMap %s: %w", key, err)
				}
				if err := admittedAs("ConfigMap "+key.String(), cur.Data[emergencyAttemptDataKey], ""); err != nil {
					return err
				}
			}
			if terminating {
				// Its deletion is under way; it holds no marker now.
				return nil
			}
			uid, rv := cur.UID, cur.ResourceVersion
			err = s.client.Delete(ctx, cur, client.Preconditions{UID: &uid, ResourceVersion: &rv})
			if apierrors.IsConflict(err) {
				// Written since it was emptied: read it again.
				lastErr = err
				continue
			}
			// The markers are gone with the update: a delete that fails
			// leaves an empty object, which the next removal deletes, and
			// one that waits for a finalizer leaves an empty one being
			// deleted.
			return nil
		default:
			cur.Data = map[string]string{emergencyAttemptDataKey: val}
			err = s.client.Update(ctx, cur) // conditioned on cur's resourceVersion
		}
		if apierrors.IsConflict(err) {
			lastErr = err
			continue
		}
		if err != nil {
			return fmt.Errorf("write emergency attempt ConfigMap %s: %w", key, err)
		}
		// The admitted object, as the create or update returned it.
		return admittedAs("ConfigMap "+key.String(), admitted.Data[emergencyAttemptDataKey], val)
	}
	return fmt.Errorf("emergency attempt ConfigMap kept conflicting: %w", lastErr)
}

// attemptWatermarkRecord is the record a watermark ConfigMap of the attempt
// is written for: the event the attempt becomes when it landed, so the
// record's own reference names the same object.
func attemptWatermarkRecord(a EmergencyAttempt) FailoverRecord {
	rec := a.event()
	rec.PromotionGtidExecuted = a.Watermark
	return rec
}

func (s *apiAttemptStore) putAttemptWatermark(ctx context.Context, a EmergencyAttempt) (string, error) {
	fg, err := s.readGroup(ctx)
	if err != nil {
		return "", err
	}
	ref, err := s.watermarks.Put(ctx, fg, attemptWatermarkRecord(a))
	if err != nil {
		return "", err
	}
	return ref.String(), nil
}

func (s *apiAttemptStore) getAttemptWatermark(ctx context.Context, a EmergencyAttempt) (string, error) {
	ref, err := parseFailoverWatermarkRef(a.WatermarkRef)
	if err != nil {
		return "", err
	}
	fg, err := s.readGroup(ctx)
	if err != nil {
		return "", err
	}
	return s.watermarks.Get(ctx, fg, ref)
}
