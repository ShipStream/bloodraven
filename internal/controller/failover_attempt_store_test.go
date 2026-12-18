package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
)

// astBase is the reference instant of the attempt store tests.
var astBase = time.Date(2030, 3, 4, 5, 6, 7, 0, time.UTC)

// astAttempt is a valid marker with id, phase, prior sequence and time
// offset (seconds after astBase).
func astAttempt(id string, phase AttemptPhase, seq int64, offset int) EmergencyAttempt {
	return EmergencyAttempt{
		V:             emergencyAttemptVersion,
		ID:            id,
		Phase:         phase,
		GroupUID:      "test-uid-123",
		PriorSequence: seq,
		Candidate:     AttemptCandidate{Site: "dc2", ServerUUID: "uuid-" + id, BootTime: 1700000000, ConnID: 42},
		AttemptAt:     astBase.Add(time.Duration(offset) * time.Second),
	}
}

func astIDs(as []EmergencyAttempt) []string {
	out := make([]string, len(as))
	for i, a := range as {
		out[i] = a.ID
	}
	return out
}

// astStore builds a fake client holding the test group plus objs, and the
// attempt store of the group bound to uid.
func astStore(t *testing.T, uid types.UID, objs ...client.Object) (client.Client, AttemptStore, types.NamespacedName) {
	t.Helper()
	fg := newTestFG()
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(append([]client.Object{fg}, objs...)...).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	return c, NewAPIAttemptStore(c, nil, nn, uid), nn
}

func astGetCM(t *testing.T, c client.Client, nn types.NamespacedName, uid types.UID) (*corev1.ConfigMap, bool) {
	t.Helper()
	var cm corev1.ConfigMap
	err := c.Get(context.Background(), types.NamespacedName{Namespace: nn.Namespace, Name: failoverAttemptObjectName(nn.Name, uid)}, &cm)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("get attempt ConfigMap: %v", err)
	}
	return &cm, true
}

func TestAttemptStoreEncodeDecodeRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		in   []EmergencyAttempt
	}{
		{"one intent", []EmergencyAttempt{astAttempt("a1", AttemptPhaseIntent, 3, 0)}},
		{"intent and prepared", []EmergencyAttempt{astAttempt("a1", AttemptPhaseIntent, 3, 0), astAttempt("a2", AttemptPhasePrepared, 4, 9)}},
		{"full prepared marker", []EmergencyAttempt{func() EmergencyAttempt {
			a := astAttempt("a3", AttemptPhasePrepared, 7, 1)
			a.PriorEvent = AttemptPriorEvent{Time: astBase.Add(-time.Hour), Target: "dc1"}
			a.Members = []string{"lion-dc1-0", "lion-dc1-1"}
			a.LegacyPaths = map[string]string{"lion-dc1-1": "/fence"}
			a.CandidateWasWritable = true
			a.Watermark = "uuid:1-100"
			a.WatermarkKnown = true
			a.LeaderIdentity = "operator-abc"
			a.Candidate.DecisionPod = "lion-dc2-0"
			a.Candidate.Hostname = "host-2"
			return a
		}()}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := make([]EmergencyAttempt, len(tc.in))
			copy(in, tc.in)
			for i := range in {
				in[i].V = 0 // the encoder stamps the version
			}
			raw, err := EncodeEmergencyAttempts(in)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			got, err := DecodeEmergencyAttempts(raw)
			if err != nil {
				t.Fatalf("decode %s: %v", raw, err)
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("round trip:\n got %+v\nwant %+v", got, tc.in)
			}
		})
	}

	t.Run("empty value holds none", func(t *testing.T) {
		for _, raw := range []string{"", "  \n"} {
			got, err := DecodeEmergencyAttempts(raw)
			if err != nil || got != nil {
				t.Fatalf("decode(%q) = %v, %v; want nil, nil", raw, got, err)
			}
		}
	})

	t.Run("encode refuses a marker without id or candidate", func(t *testing.T) {
		noID := astAttempt("", AttemptPhaseIntent, 1, 0)
		noSite := astAttempt("x", AttemptPhaseIntent, 1, 0)
		noSite.Candidate.Site = ""
		for _, a := range []EmergencyAttempt{noID, noSite} {
			if _, err := EncodeEmergencyAttempts([]EmergencyAttempt{a}); err == nil {
				t.Fatalf("encode(%+v) = nil error", a)
			}
		}
	})

	malformed := map[string]string{
		"not json":       "{not json",
		"an object":      `{"v":1,"id":"a","phase":"intent","candidate":{"site":"dc2"}}`,
		"other version":  `[{"v":2,"id":"a","phase":"intent","candidate":{"site":"dc2"}}]`,
		"no version":     `[{"id":"a","phase":"intent","candidate":{"site":"dc2"}}]`,
		"no id":          `[{"v":1,"phase":"intent","candidate":{"site":"dc2"}}]`,
		"no candidate":   `[{"v":1,"id":"a","phase":"intent","candidate":{}}]`,
		"unknown phase":  `[{"v":1,"id":"a","phase":"committed","candidate":{"site":"dc2"}}]`,
		"one bad of two": `[{"v":1,"id":"a","phase":"intent","candidate":{"site":"dc2"}},{"v":1,"id":"b","phase":"","candidate":{"site":"dc2"}}]`,
	}
	for name, raw := range malformed {
		t.Run("malformed/"+name, func(t *testing.T) {
			if got, err := DecodeEmergencyAttempts(raw); err == nil {
				t.Fatalf("decode(%s) = %+v, nil; want an error", raw, got)
			}
		})
	}
}

func TestAttemptStoreUpsertAndWithout(t *testing.T) {
	intent, prepared := AttemptPhaseIntent, AttemptPhasePrepared
	tests := []struct {
		name    string
		stored  []EmergencyAttempt
		add     EmergencyAttempt
		want    []string
		wantErr error
	}{
		{
			name:   "adds beside the others",
			stored: []EmergencyAttempt{astAttempt("a1", intent, 1, 0)},
			add:    astAttempt("a2", intent, 1, 1),
			want:   []string{"a1", "a2"},
		},
		{
			name:   "replaces by id",
			stored: []EmergencyAttempt{astAttempt("a1", intent, 1, 0), astAttempt("a2", intent, 1, 1)},
			add:    astAttempt("a1", prepared, 1, 0),
			want:   []string{"a2", "a1"},
		},
		{
			name: "drops the oldest intent by time",
			stored: []EmergencyAttempt{
				astAttempt("a2", intent, 1, 2), astAttempt("a1", intent, 1, 1),
				astAttempt("a3", intent, 1, 3), astAttempt("a4", intent, 1, 4),
			},
			add:  astAttempt("a5", intent, 1, 5),
			want: []string{"a2", "a3", "a4", "a5"},
		},
		{
			name: "drops the oldest intent by prior sequence before time",
			stored: []EmergencyAttempt{
				astAttempt("late-but-old", intent, 1, 100), astAttempt("b", intent, 2, 1),
				astAttempt("c", intent, 2, 2), astAttempt("d", intent, 2, 3),
			},
			add:  astAttempt("e", intent, 2, 4),
			want: []string{"b", "c", "d", "e"},
		},
		{
			name: "drops the oldest intent by id on a tie",
			stored: []EmergencyAttempt{
				astAttempt("b", intent, 1, 0), astAttempt("a", intent, 1, 0),
				astAttempt("c", intent, 1, 0), astAttempt("d", intent, 1, 0),
			},
			add:  astAttempt("e", intent, 1, 0),
			want: []string{"b", "c", "d", "e"},
		},
		{
			name: "never drops a prepared marker, even an older one",
			stored: []EmergencyAttempt{
				astAttempt("p1", prepared, 1, 0), astAttempt("p2", prepared, 1, 1),
				astAttempt("p3", prepared, 1, 2), astAttempt("i4", intent, 1, 9),
			},
			add:  astAttempt("a5", intent, 1, 10),
			want: []string{"p1", "p2", "p3", "a5"},
		},
		{
			name: "full of prepared markers refuses a new intent",
			stored: []EmergencyAttempt{
				astAttempt("p1", prepared, 1, 0), astAttempt("p2", prepared, 1, 1),
				astAttempt("p3", prepared, 1, 2), astAttempt("p4", prepared, 1, 3),
			},
			add:     astAttempt("a5", intent, 1, 10),
			wantErr: errAttemptStoreFull,
		},
		{
			name: "full of prepared markers refuses a new prepared",
			stored: []EmergencyAttempt{
				astAttempt("p1", prepared, 1, 0), astAttempt("p2", prepared, 1, 1),
				astAttempt("p3", prepared, 1, 2), astAttempt("p4", prepared, 1, 3),
			},
			add:     astAttempt("a5", prepared, 1, 10),
			wantErr: errAttemptStoreFull,
		},
		{
			name: "full of prepared markers still replaces one of them",
			stored: []EmergencyAttempt{
				astAttempt("p1", prepared, 1, 0), astAttempt("p2", prepared, 1, 1),
				astAttempt("p3", prepared, 1, 2), astAttempt("p4", prepared, 1, 3),
			},
			add:  astAttempt("p2", prepared, 1, 1),
			want: []string{"p1", "p3", "p4", "p2"},
		},
		{
			name: "the new marker itself is never the one dropped",
			stored: []EmergencyAttempt{
				astAttempt("p1", prepared, 5, 0), astAttempt("p2", prepared, 5, 1),
				astAttempt("p3", prepared, 5, 2), astAttempt("i4", intent, 5, 3),
			},
			add:  astAttempt("old-new", intent, 1, 0),
			want: []string{"p1", "p2", "p3", "old-new"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := append([]EmergencyAttempt(nil), tc.stored...)
			got, err := ApplyAttemptWrite(tc.stored, tc.add, nil)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("upsert err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("upsert: %v", err)
			}
			if ids := astIDs(got); !reflect.DeepEqual(ids, tc.want) {
				t.Fatalf("upsert ids = %v, want %v", ids, tc.want)
			}
			for _, a := range got {
				if a.ID == tc.add.ID && !reflect.DeepEqual(a, tc.add) {
					t.Fatalf("upserted marker = %+v, want %+v", a, tc.add)
				}
			}
			if !reflect.DeepEqual(tc.stored, before) {
				t.Fatalf("upsert changed its input: %v", astIDs(tc.stored))
			}
		})
	}

	t.Run("withoutAttempt removes only the id", func(t *testing.T) {
		as := []EmergencyAttempt{astAttempt("a1", intent, 1, 0), astAttempt("a2", prepared, 1, 1), astAttempt("a3", intent, 1, 2)}
		got, found := withoutAttempt(as, "a2")
		if !found || !reflect.DeepEqual(astIDs(got), []string{"a1", "a3"}) {
			t.Fatalf("withoutAttempt(a2) = %v, %v", astIDs(got), found)
		}
		got, found = withoutAttempt(as, "zz")
		if found || !reflect.DeepEqual(astIDs(got), []string{"a1", "a2", "a3"}) {
			t.Fatalf("withoutAttempt(zz) = %v, %v", astIDs(got), found)
		}
		if len(as) != 3 {
			t.Fatal("withoutAttempt changed its input")
		}
	})
}

func TestAttemptStoreIDAndObjectName(t *testing.T) {
	id := emergencyAttemptID("leader-1", "dc2", astBase, 7)
	if id != emergencyAttemptID("leader-1", "dc2", astBase, 7) {
		t.Fatal("emergencyAttemptID is not deterministic")
	}
	if len(id) != 16 {
		t.Fatalf("emergencyAttemptID length = %d, want 16", len(id))
	}
	for name, other := range map[string]string{
		"leader":    emergencyAttemptID("leader-2", "dc2", astBase, 7),
		"candidate": emergencyAttemptID("leader-1", "dc1", astBase, 7),
		"time":      emergencyAttemptID("leader-1", "dc2", astBase.Add(time.Nanosecond), 7),
		"sequence":  emergencyAttemptID("leader-1", "dc2", astBase, 8),
	} {
		if other == id {
			t.Errorf("emergencyAttemptID ignores the %s", name)
		}
	}

	name := failoverAttemptObjectName("lion", "uid-a")
	if name != failoverAttemptObjectName("lion", "uid-a") {
		t.Fatal("failoverAttemptObjectName is not stable")
	}
	if !strings.HasPrefix(name, "lion-emergency-attempt-") || len(name) != len("lion-emergency-attempt-")+failoverWatermarkNameDigits {
		t.Fatalf("failoverAttemptObjectName = %q", name)
	}
	if name == failoverAttemptObjectName("lion", "uid-b") {
		t.Fatal("failoverAttemptObjectName does not depend on the uid")
	}
	if name == failoverAttemptObjectName("tiger", "uid-a") {
		t.Fatal("failoverAttemptObjectName does not depend on the group")
	}
	long := failoverAttemptObjectName(strings.Repeat("g", 250), "uid-a")
	if len(long) > 253 {
		t.Fatalf("failoverAttemptObjectName of a long group is %d characters", len(long))
	}
}

func TestAttemptStoreEventAndOrdering(t *testing.T) {
	a := astAttempt("a1", AttemptPhasePrepared, 3, 0)
	a.AttemptAt = time.Date(2030, 3, 4, 5, 6, 7, 999_000_000, time.FixedZone("X", 3600))
	ev := a.event()
	want := FailoverRecord{LastFailover: time.Date(2030, 3, 4, 4, 6, 7, 0, time.UTC), LastFailoverTarget: "dc2"}
	if !ev.LastFailover.Equal(want.LastFailover) || ev.LastFailover.Location() != time.UTC || ev.LastFailoverTarget != "dc2" ||
		ev.PromotionGtidExecuted != "" || ev.Sequence != 0 {
		t.Fatalf("event() = %+v, want %+v", ev, want)
	}

	tests := []struct {
		name string
		a, b EmergencyAttempt
		want bool
	}{
		{"higher prior sequence wins over a later time", astAttempt("a", AttemptPhaseIntent, 5, 0), astAttempt("b", AttemptPhaseIntent, 4, 100), true},
		{"lower prior sequence", astAttempt("a", AttemptPhaseIntent, 4, 100), astAttempt("b", AttemptPhaseIntent, 5, 0), false},
		{"later time", astAttempt("a", AttemptPhaseIntent, 5, 2), astAttempt("b", AttemptPhaseIntent, 5, 1), true},
		{"earlier time", astAttempt("z", AttemptPhaseIntent, 5, 1), astAttempt("b", AttemptPhaseIntent, 5, 2), false},
		{"higher id on a tie", astAttempt("b", AttemptPhaseIntent, 5, 1), astAttempt("a", AttemptPhaseIntent, 5, 1), true},
		{"lower id on a tie", astAttempt("a", AttemptPhaseIntent, 5, 1), astAttempt("b", AttemptPhaseIntent, 5, 1), false},
		{"itself", astAttempt("a", AttemptPhaseIntent, 5, 1), astAttempt("a", AttemptPhaseIntent, 5, 1), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := newerAttempt(tc.a, tc.b); got != tc.want {
				t.Fatalf("newerAttempt = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAttemptStoreAPIWriteReadDelete(t *testing.T) {
	for _, kind := range attemptStoreKinds {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			c, store, nn := astStore(t, "test-uid-123")
			got, err := store.ReadAttempts(ctx, kind)
			if err != nil || len(got) != 0 {
				t.Fatalf("empty store: %v, %v", got, err)
			}
			a1 := astAttempt("a1", AttemptPhaseIntent, 3, 0)
			if err := store.WriteAttempt(ctx, kind, a1); err != nil {
				t.Fatalf("write a1: %v", err)
			}
			got, err = store.ReadAttempts(ctx, kind)
			if err != nil || !reflect.DeepEqual(got, []EmergencyAttempt{a1}) {
				t.Fatalf("read after write: %+v, %v", got, err)
			}

			a1p := a1
			a1p.Phase = AttemptPhasePrepared
			a1p.Watermark, a1p.WatermarkKnown = "uuid:1-10", true
			if err := store.WriteAttempt(ctx, kind, a1p); err != nil {
				t.Fatalf("write a1 prepared: %v", err)
			}
			a2 := astAttempt("a2", AttemptPhaseIntent, 3, 5)
			if err := store.WriteAttempt(ctx, kind, a2); err != nil {
				t.Fatalf("write a2: %v", err)
			}
			got, err = store.ReadAttempts(ctx, kind)
			if err != nil || !reflect.DeepEqual(got, []EmergencyAttempt{a1p, a2}) {
				t.Fatalf("read after replace: %+v, %v", got, err)
			}

			// The other store is untouched.
			other := AttemptStoreConfigMap
			if kind == AttemptStoreConfigMap {
				other = AttemptStoreAnnotation
			}
			if got, err := store.ReadAttempts(ctx, other); err != nil || len(got) != 0 {
				t.Fatalf("the %s store holds %+v, %v", other, got, err)
			}

			// A late intent write of a1 (its answer lost, landing after
			// the prepared one) and a delete conditioned on the intent
			// state change nothing: the store's state only moves forward.
			if err := store.WriteAttempt(ctx, kind, a1); err != nil {
				t.Fatalf("late intent write a1: %v", err)
			}
			if err := store.DeleteAttempt(ctx, kind, a1); err != nil {
				t.Fatalf("delete a1 intent: %v", err)
			}
			got, err = store.ReadAttempts(ctx, kind)
			if err != nil || !reflect.DeepEqual(got, []EmergencyAttempt{a1p, a2}) {
				t.Fatalf("a late intent write or an intent delete moved a1 back: %+v, %v", got, err)
			}

			if err := store.DeleteAttempt(ctx, kind, a1p); err != nil {
				t.Fatalf("delete a1: %v", err)
			}
			if err := store.DeleteAttempt(ctx, kind, astAttempt("absent", AttemptPhaseIntent, 1, 1)); err != nil {
				t.Fatalf("delete absent: %v", err)
			}
			got, err = store.ReadAttempts(ctx, kind)
			if err != nil || !reflect.DeepEqual(got, []EmergencyAttempt{a2}) {
				t.Fatalf("read after delete: %+v, %v", got, err)
			}

			if err := store.DeleteAttempt(ctx, kind, a2); err != nil {
				t.Fatalf("delete a2: %v", err)
			}
			got, err = store.ReadAttempts(ctx, kind)
			if err != nil || len(got) != 0 {
				t.Fatalf("read after deleting the last: %+v, %v", got, err)
			}
			switch kind {
			case AttemptStoreAnnotation:
				if _, ok := getFGByKey(t, c, nn).Annotations[v1beta1.EmergencyPromotionAttemptAnnotation]; ok {
					t.Fatal("the annotation stays after its last marker was deleted")
				}
			case AttemptStoreConfigMap:
				if _, ok := astGetCM(t, c, nn, "test-uid-123"); ok {
					t.Fatal("the ConfigMap stays after its last marker was deleted")
				}
			}
			if err := store.DeleteAttempt(ctx, kind, a2); err != nil {
				t.Fatalf("delete from an empty store: %v", err)
			}
		})
	}
}

func TestAttemptStoreAPIConfigMapIsOwnedAndLabelled(t *testing.T) {
	ctx := context.Background()
	c, store, nn := astStore(t, "test-uid-123")
	if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a1", AttemptPhaseIntent, 1, 0)); err != nil {
		t.Fatalf("write: %v", err)
	}
	cm, ok := astGetCM(t, c, nn, "test-uid-123")
	if !ok {
		t.Fatal("no attempt ConfigMap")
	}
	owner := metav1.GetControllerOf(cm)
	if owner == nil || owner.UID != "test-uid-123" || owner.Kind != "MysqlFailoverGroup" || owner.Name != nn.Name ||
		owner.APIVersion != v1beta1.GroupVersion.String() || owner.BlockOwnerDeletion == nil || !*owner.BlockOwnerDeletion {
		t.Fatalf("controller owner reference = %+v", owner)
	}
	wantLabels := map[string]string{
		v1beta1.ResourceLabel:         "emergency-attempt",
		v1beta1.FailoverGroupUIDLabel: "test-uid-123",
		v1beta1.FailoverGroupLabel:    nn.Name,
	}
	for k, v := range wantLabels {
		if cm.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, cm.Labels[k], v)
		}
	}
	if _, err := DecodeEmergencyAttempts(cm.Data[emergencyAttemptDataKey]); err != nil || cm.Data[emergencyAttemptDataKey] == "" {
		t.Fatalf("data %q: %v", cm.Data[emergencyAttemptDataKey], err)
	}
}

func TestAttemptStoreAPIGroupReplaced(t *testing.T) {
	for _, kind := range attemptStoreKinds {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			c, store, nn := astStore(t, "an-older-incarnation")
			err := store.WriteAttempt(ctx, kind, astAttempt("a1", AttemptPhaseIntent, 1, 0))
			if !errors.Is(err, errFailoverGroupReplaced) {
				t.Fatalf("write to a replaced group: %v, want errFailoverGroupReplaced", err)
			}
			if _, ok := getFGByKey(t, c, nn).Annotations[v1beta1.EmergencyPromotionAttemptAnnotation]; ok {
				t.Fatal("a marker was written to the annotation of a replaced group")
			}
			if _, ok := astGetCM(t, c, nn, "an-older-incarnation"); ok {
				t.Fatal("a marker ConfigMap was written for a replaced group")
			}
		})
	}
}

func TestAttemptStoreAPIConfigMapNameTaken(t *testing.T) {
	ctx := context.Background()
	nn := types.NamespacedName{Namespace: newTestFG().Namespace, Name: newTestFG().Name}
	foreign := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: nn.Namespace, Name: failoverAttemptObjectName(nn.Name, "test-uid-123")},
		Data:       map[string]string{"other": "data"},
	}
	// Labelled like ours but not controlled by the group.
	labelledOnly := foreign.DeepCopy()
	labelledOnly.Labels = map[string]string{v1beta1.ResourceLabel: "emergency-attempt", v1beta1.FailoverGroupUIDLabel: "test-uid-123"}
	// Controlled by the group but not labelled as its attempt ConfigMap.
	controller := true
	ownedOnly := foreign.DeepCopy()
	ownedOnly.OwnerReferences = []metav1.OwnerReference{{APIVersion: v1beta1.GroupVersion.String(), Kind: "MysqlFailoverGroup",
		Name: nn.Name, UID: "test-uid-123", Controller: &controller}}

	for name, squatter := range map[string]*corev1.ConfigMap{"foreign": foreign, "labelled only": labelledOnly, "owned only": ownedOnly} {
		t.Run(name, func(t *testing.T) {
			c, store, _ := astStore(t, "test-uid-123", squatter.DeepCopy())
			before, _ := astGetCM(t, c, nn, "test-uid-123")
			if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a1", AttemptPhaseIntent, 1, 0)); !errors.Is(err, errAttemptStoreConflict) {
				t.Fatalf("write: %v, want errAttemptStoreConflict", err)
			}
			if _, err := store.ReadAttempts(ctx, AttemptStoreConfigMap); !errors.Is(err, errAttemptStoreConflict) {
				t.Fatalf("read: %v, want errAttemptStoreConflict", err)
			}
			if err := store.DeleteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a1", AttemptPhaseIntent, 1, 0)); !errors.Is(err, errAttemptStoreConflict) {
				t.Fatalf("delete: %v, want errAttemptStoreConflict", err)
			}
			after, ok := astGetCM(t, c, nn, "test-uid-123")
			if !ok || after.ResourceVersion != before.ResourceVersion || !reflect.DeepEqual(after.Data, before.Data) {
				t.Fatalf("the squatter was modified: %+v", after)
			}
			// The annotation store is unaffected.
			if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, astAttempt("a1", AttemptPhaseIntent, 1, 0)); err != nil {
				t.Fatalf("annotation write beside a squatter: %v", err)
			}
		})
	}
}

func TestAttemptStoreAPIMalformedValueIsNotRewritten(t *testing.T) {
	const bad = `[{"v":99,"id":"future","phase":"intent","candidate":{"site":"dc2"}}]`
	t.Run(string(AttemptStoreAnnotation), func(t *testing.T) {
		ctx := context.Background()
		fg := newTestFG()
		fg.Annotations = map[string]string{v1beta1.EmergencyPromotionAttemptAnnotation: bad}
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		store := NewAPIAttemptStore(c, c, nn, fg.UID)
		if _, err := store.ReadAttempts(ctx, AttemptStoreAnnotation); err == nil {
			t.Fatal("read of a malformed annotation succeeded")
		}
		if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, astAttempt("a1", AttemptPhaseIntent, 1, 0)); err == nil {
			t.Fatal("write over a malformed annotation succeeded")
		}
		if err := store.DeleteAttempt(ctx, AttemptStoreAnnotation, astAttempt("future", AttemptPhaseIntent, 1, 0)); err == nil {
			t.Fatal("delete from a malformed annotation succeeded")
		}
		if got := getFGByKey(t, c, nn).Annotations[v1beta1.EmergencyPromotionAttemptAnnotation]; got != bad {
			t.Fatalf("the malformed annotation was rewritten to %q", got)
		}
		// The ConfigMap store still takes the marker.
		if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a1", AttemptPhaseIntent, 1, 0)); err != nil {
			t.Fatalf("ConfigMap write beside a malformed annotation: %v", err)
		}
	})
	t.Run(string(AttemptStoreConfigMap), func(t *testing.T) {
		ctx := context.Background()
		c, store, nn := astStore(t, "test-uid-123")
		if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a1", AttemptPhaseIntent, 1, 0)); err != nil {
			t.Fatalf("write: %v", err)
		}
		cm, _ := astGetCM(t, c, nn, "test-uid-123")
		cm.Data[emergencyAttemptDataKey] = bad
		if err := c.Update(ctx, cm); err != nil {
			t.Fatalf("corrupt the ConfigMap: %v", err)
		}
		if _, err := store.ReadAttempts(ctx, AttemptStoreConfigMap); err == nil {
			t.Fatal("read of a malformed ConfigMap succeeded")
		}
		if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, astAttempt("a2", AttemptPhaseIntent, 1, 0)); err == nil {
			t.Fatal("write over a malformed ConfigMap succeeded")
		}
		if err := store.DeleteAttempt(ctx, AttemptStoreConfigMap, astAttempt("future", AttemptPhaseIntent, 1, 0)); err == nil {
			t.Fatal("delete from a malformed ConfigMap succeeded")
		}
		if got, ok := astGetCM(t, c, nn, "test-uid-123"); !ok || got.Data[emergencyAttemptDataKey] != bad {
			t.Fatalf("the malformed ConfigMap was rewritten: %+v", got)
		}
	})
}

func TestAttemptStoreAPIUnknownKind(t *testing.T) {
	ctx := context.Background()
	_, store, _ := astStore(t, "test-uid-123")
	if err := store.WriteAttempt(ctx, "status", astAttempt("a1", AttemptPhaseIntent, 1, 0)); err == nil {
		t.Fatal("write to an unknown store succeeded")
	}
	if _, err := store.ReadAttempts(ctx, "status"); err == nil {
		t.Fatal("read of an unknown store succeeded")
	}
}

// astRecorder is the incarnation-bound annotation recorder of the test
// group, with a clock an hour past astBase.
func astRecorder(c client.Client, nn types.NamespacedName) AttemptClearingRecorder {
	return NewAnnotationFailoverStateRecorderFor(c, c, nn, "test-uid-123", clock.NewFakeClock(astBase.Add(time.Hour))).(AttemptClearingRecorder)
}

func TestRecordFailoverStateClearingAttempt(t *testing.T) {
	ctx := context.Background()
	m1 := astAttempt("m1", AttemptPhasePrepared, 1, 0)
	m2 := astAttempt("m2", AttemptPhaseIntent, 1, 30)
	m2.Candidate.Site = "dc1"

	t.Run("removes the marker in the same patch", func(t *testing.T) {
		c, store, nn := astStore(t, "test-uid-123")
		for _, m := range []EmergencyAttempt{m1, m2} {
			if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, m); err != nil {
				t.Fatalf("write %s: %v", m.ID, err)
			}
		}
		fg := getFGByKey(t, c, nn)
		fg.Annotations["unrelated"] = "kept"
		if err := c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
		rv := fg.ResourceVersion

		rec := m1.event()
		rec.Sequence = 2
		rec.PromotionGtidExecuted = "uuid:1-10"
		if err := astRecorder(c, nn).RecordFailoverStateClearingAttempt(ctx, rec, m1.ID); err != nil {
			t.Fatalf("record clearing m1: %v", err)
		}
		fg = getFGByKey(t, c, nn)
		if fg.ResourceVersion == rv {
			t.Fatal("nothing was written")
		}
		stored, err := FailoverRecordFromAnnotations(fg.Annotations)
		if err != nil || stored != rec {
			t.Fatalf("stored record = %+v, %v; want %+v", stored, err, rec)
		}
		left, err := store.ReadAttempts(ctx, AttemptStoreAnnotation)
		if err != nil || !reflect.DeepEqual(left, []EmergencyAttempt{m2}) {
			t.Fatalf("markers left = %+v, %v; want m2 only", left, err)
		}
		if fg.Annotations["unrelated"] != "kept" {
			t.Fatal("an unrelated annotation was dropped")
		}

		rec2 := m2.event()
		rec2.Sequence = 3
		if err := astRecorder(c, nn).RecordFailoverStateClearingAttempt(ctx, rec2, m2.ID); err != nil {
			t.Fatalf("record clearing m2: %v", err)
		}
		fg = getFGByKey(t, c, nn)
		if _, ok := fg.Annotations[v1beta1.EmergencyPromotionAttemptAnnotation]; ok {
			t.Fatal("the marker annotation stays after its last marker was cleared")
		}
		if stored, err := FailoverRecordFromAnnotations(fg.Annotations); err != nil || stored != rec2 {
			t.Fatalf("stored record = %+v, %v; want %+v", stored, err, rec2)
		}
	})

	t.Run("a record already stored still removes the marker", func(t *testing.T) {
		c, store, nn := astStore(t, "test-uid-123")
		rec := m1.event()
		rec.Sequence = 2
		if err := astRecorder(c, nn).(FailoverStateRecorder).RecordFailoverState(ctx, rec); err != nil {
			t.Fatalf("record: %v", err)
		}
		for _, m := range []EmergencyAttempt{m1, m2} {
			if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, m); err != nil {
				t.Fatalf("write %s: %v", m.ID, err)
			}
		}
		before := getFGByKey(t, c, nn)
		if err := astRecorder(c, nn).RecordFailoverStateClearingAttempt(ctx, rec, m1.ID); err != nil {
			t.Fatalf("record clearing m1: %v", err)
		}
		after := getFGByKey(t, c, nn)
		if !reflect.DeepEqual(ownedFailoverAnnotations(after.Annotations), ownedFailoverAnnotations(before.Annotations)) {
			t.Fatalf("the stored record changed: %v -> %v", ownedFailoverAnnotations(before.Annotations), ownedFailoverAnnotations(after.Annotations))
		}
		left, err := store.ReadAttempts(ctx, AttemptStoreAnnotation)
		if err != nil || !reflect.DeepEqual(left, []EmergencyAttempt{m2}) {
			t.Fatalf("markers left = %+v, %v; want m2 only", left, err)
		}

		// Nothing left to do: no write.
		rv := after.ResourceVersion
		if err := astRecorder(c, nn).RecordFailoverStateClearingAttempt(ctx, rec, m1.ID); err != nil {
			t.Fatalf("repeat: %v", err)
		}
		if getFGByKey(t, c, nn).ResourceVersion != rv {
			t.Fatal("a write that changes nothing was sent")
		}
	})

	t.Run("an unknown id leaves the markers", func(t *testing.T) {
		c, store, nn := astStore(t, "test-uid-123")
		if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, m2); err != nil {
			t.Fatal(err)
		}
		rec := m1.event()
		if err := astRecorder(c, nn).RecordFailoverStateClearingAttempt(ctx, rec, "unknown"); err != nil {
			t.Fatalf("record: %v", err)
		}
		if stored, err := FailoverRecordFromAnnotations(getFGByKey(t, c, nn).Annotations); err != nil || stored != rec {
			t.Fatalf("stored record = %+v, %v", stored, err)
		}
		left, err := store.ReadAttempts(ctx, AttemptStoreAnnotation)
		if err != nil || !reflect.DeepEqual(left, []EmergencyAttempt{m2}) {
			t.Fatalf("markers = %+v, %v; want m2", left, err)
		}
	})

	t.Run("refuses a zero record or an empty id", func(t *testing.T) {
		c, store, nn := astStore(t, "test-uid-123")
		if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, m1); err != nil {
			t.Fatal(err)
		}
		rv := getFGByKey(t, c, nn).ResourceVersion
		r := astRecorder(c, nn)
		if err := r.RecordFailoverStateClearingAttempt(ctx, FailoverRecord{}, m1.ID); err == nil {
			t.Fatal("a zero record was accepted")
		}
		if err := r.RecordFailoverStateClearingAttempt(ctx, m1.event(), ""); err == nil {
			t.Fatal("an empty attempt id was accepted")
		}
		if getFGByKey(t, c, nn).ResourceVersion != rv {
			t.Fatal("a refused call wrote the group")
		}
	})

	t.Run("refuses a replaced group", func(t *testing.T) {
		c, store, nn := astStore(t, "test-uid-123")
		if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, m1); err != nil {
			t.Fatal(err)
		}
		r := NewAnnotationFailoverStateRecorderFor(c, c, nn, "an-older-incarnation", clock.NewFakeClock(astBase.Add(time.Hour))).(AttemptClearingRecorder)
		if err := r.RecordFailoverStateClearingAttempt(ctx, m1.event(), m1.ID); !errors.Is(err, errFailoverGroupReplaced) {
			t.Fatalf("record on a replaced group: %v, want errFailoverGroupReplaced", err)
		}
		if left, err := store.ReadAttempts(ctx, AttemptStoreAnnotation); err != nil || len(left) != 1 {
			t.Fatalf("markers = %+v, %v; want m1 kept", left, err)
		}
	})
}
