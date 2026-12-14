package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Random MysqlDatabase worlds for the arbitration equivalence and peer
// handler property tests. Every pool is small so that names, databases,
// owner Secrets and creation times collide often: collisions are where the
// arbitration rules live.

const (
	arbNamespace      = "arb"
	arbOtherNamespace = "arb-other"
	// arbBrokenSecret is an owner Secret whose read fails with an error
	// other than NotFound.
	arbBrokenSecret = "s-broken"
)

var (
	arbGroups      = []string{"main", "main", "main", "aux"}
	arbDatabases   = []string{"db1", "db2", "db3", "db4"}
	arbSecrets     = []string{"s1", "s2", "s3", "s-missing", arbBrokenSecret}
	arbUserSecrets = []string{"us1", "us2", "us3"}
	arbUsernames   = []string{"u1", "u2", "u3", "u4", "u5"}
	arbHostSets    = [][]string{nil, {"%"}, {"10.0.%"}, {"%", "10.0.%"}}
	// arbSecretUsers is what each owner Secret resolves to; s-missing does
	// not exist. s1 and s3 resolve to the same username on purpose.
	arbSecretUsers  = map[string]string{"s1": "u1", "s2": "u2", "s3": "u1"}
	arbOtherReasons = []string{v1beta1.ReasonMySQLError, v1beta1.ReasonPrimaryUnavailable,
		v1beta1.ReasonGrantUserMissing, v1beta1.ReasonApplying, v1beta1.ReasonDatabaseReconciled}
	arbBlockingReasons = []string{v1beta1.ReasonDatabaseNameConflict, v1beta1.ReasonOwnerConflict,
		v1beta1.ReasonUserClaimedBySibling, v1beta1.ReasonPeerOwnerSecretMissing}
)

func arbPick[T any](rng *rand.Rand, pool []T) T { return pool[rng.IntN(len(pool))] }

func arbMaybe(rng *rand.Rand, pool []string, pEmpty float64) string {
	if rng.Float64() < pEmpty {
		return ""
	}
	return arbPick(rng, pool)
}

func arbHosts(rng *rand.Rand) []string {
	return slices.Clone(arbPick(rng, arbHostSets))
}

// arbRandomCR builds one CR. The base time is fixed so that the three
// creation times tie often and the name tie-break is exercised.
func arbRandomCR(rng *rand.Rand, ns, name string) *v1beta1.MysqlDatabase {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         ns,
			CreationTimestamp: metav1.NewTime(base.Add(time.Duration(rng.IntN(3)) * time.Hour)),
			Finalizers:        []string{v1beta1.MysqlDatabaseFinalizer},
			Generation:        1,
		},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: arbPick(rng, arbGroups)},
			DatabaseName:     arbPick(rng, arbDatabases),
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: arbPick(rng, arbSecrets)},
		},
	}
	if rng.IntN(10) == 0 {
		now := metav1.NewTime(base.Add(48 * time.Hour))
		m.DeletionTimestamp = &now
	}
	for range rng.IntN(3) {
		m.Spec.Grants = append(m.Spec.Grants, v1beta1.MysqlDatabaseGrant{
			Username: arbPick(rng, arbUsernames), Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect},
		})
	}
	for _, s := range arbUserSecrets {
		if rng.IntN(3) == 0 {
			m.Spec.Users = append(m.Spec.Users, v1beta1.MysqlDatabaseUser{SecretName: s, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
		}
	}
	arbRandomStatus(rng, &m.Status)
	return m
}

func arbRandomStatus(rng *rand.Rand, st *v1beta1.MysqlDatabaseStatus) {
	*st = v1beta1.MysqlDatabaseStatus{}
	st.OwnerUser = arbMaybe(rng, arbUsernames, 0.35)
	if st.OwnerUser != "" {
		st.OwnerHosts = arbHosts(rng)
	}
	if rng.IntN(4) == 0 {
		st.PendingOwnerUser = arbPick(rng, arbUsernames)
		st.PendingOwnerHosts = arbHosts(rng)
	}
	for _, s := range arbUserSecrets {
		if rng.IntN(4) != 0 {
			continue
		}
		state := v1beta1.MysqlDatabaseUserState{SecretName: s, Username: arbMaybe(rng, arbUsernames, 0.2), Hosts: arbHosts(rng)}
		if rng.IntN(4) == 0 {
			state.PendingUsername = arbPick(rng, arbUsernames)
			state.PendingHosts = arbHosts(rng)
		}
		st.AppliedUsers = append(st.AppliedUsers, state)
	}
	switch rng.IntN(4) {
	case 0:
		st.Phase = v1beta1.MysqlDatabasePhaseReady
		st.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonDatabaseReconciled}}
	case 1:
		st.Phase = v1beta1.MysqlDatabasePhaseFailed
		st.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: arbPick(rng, arbBlockingReasons)}}
	case 2:
		st.Phase = v1beta1.MysqlDatabasePhaseFailed
		st.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: arbPick(rng, arbOtherReasons)}}
	}
}

// arbRandomWorld is 2-9 CRs in arbNamespace plus 0-2 in arbOtherNamespace.
func arbRandomWorld(rng *rand.Rand) []*v1beta1.MysqlDatabase {
	var out []*v1beta1.MysqlDatabase
	n := 2 + rng.IntN(8)
	for i := range n {
		out = append(out, arbRandomCR(rng, arbNamespace, fmt.Sprintf("tenant-%c", 'a'+i)))
	}
	for i := range rng.IntN(3) {
		out = append(out, arbRandomCR(rng, arbOtherNamespace, fmt.Sprintf("tenant-%c", 'a'+i)))
	}
	return out
}

// arbSecretObjects is every owner Secret that exists, in both namespaces.
func arbSecretObjects() []client.Object {
	var out []client.Object
	for _, ns := range []string{arbNamespace, arbOtherNamespace} {
		for name, user := range arbSecretUsers {
			out = append(out, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
				Data:       map[string][]byte{"username": []byte(user), "password": []byte("pw")},
			})
		}
		out = append(out, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: arbBrokenSecret, Namespace: ns},
			Data:       map[string][]byte{"username": []byte("u1"), "password": []byte("pw")},
		})
	}
	return out
}

var errArbBrokenSecret = errors.New("etcdserver: request timed out")

// arbClient is a fake client holding the world, every MysqlDatabase index
// registered as production registers them, and a Secret read that fails for
// arbBrokenSecret.
func arbClient(world []*v1beta1.MysqlDatabase) client.Client {
	b := fake.NewClientBuilder().
		WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlDatabase{})
	withMysqlDatabaseIndexes(b)
	objs := arbSecretObjects()
	for _, m := range world {
		objs = append(objs, m.DeepCopy())
	}
	return b.WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok && key.Name == arbBrokenSecret {
				return errArbBrokenSecret
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
}

// arbSecretUser is the reference's owner-Secret resolver over the same
// client the reconciler reads.
func arbSecretUser(ctx context.Context, c client.Client) func(*v1beta1.MysqlDatabase) (string, error) {
	return func(m *v1beta1.MysqlDatabase) (string, error) {
		var s corev1.Secret
		if err := c.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.Owner.SecretName}, &s); err != nil {
			return "", err
		}
		return string(s.Data["username"]), nil
	}
}

// arbRankSorted returns the namespace's CRs in rank order: one order the
// cache could have listed them in, and the one the index-backed lookups use.
func arbRankSorted(world []*v1beta1.MysqlDatabase, ns string) *v1beta1.MysqlDatabaseList {
	var items []v1beta1.MysqlDatabase
	for _, m := range world {
		if m.Namespace == ns {
			items = append(items, *m.DeepCopy())
		}
	}
	slices.SortFunc(items, func(a, b v1beta1.MysqlDatabase) int {
		if refMdbOutranks(&a, &b) {
			return -1
		}
		return 1
	})
	return &v1beta1.MysqlDatabaseList{Items: items}
}

// arbUsersFor resolves self's users[] entries to random usernames, as the
// reconciler's Secret reads would.
func arbUsersFor(rng *rand.Rand, self *v1beta1.MysqlDatabase) []tenantUserInput {
	var users []tenantUserInput
	for _, e := range self.Spec.Users {
		users = append(users, tenantUserInput{entry: e, username: arbPick(rng, arbUsernames), hosts: e.EffectiveHosts()})
	}
	return users
}

// withMysqlDatabaseIndexes registers the production MysqlDatabase indexes
// on a fake client builder.
func withMysqlDatabaseIndexes(b *fake.ClientBuilder) *fake.ClientBuilder {
	if err := RegisterMysqlDatabaseIndexes(context.Background(), fakeBuilderIndexer{b}); err != nil {
		panic(err)
	}
	return b
}

// fakeBuilderIndexer adapts a fake client builder to client.FieldIndexer so
// tests register exactly the indexes SetupWithManager registers.
type fakeBuilderIndexer struct{ b *fake.ClientBuilder }

func (i fakeBuilderIndexer) IndexField(_ context.Context, obj client.Object, field string, fn client.IndexerFunc) error {
	i.b.WithIndex(obj, field, fn)
	return nil
}

// arbMemClient is an in-memory client.Reader over a world, serving the
// MysqlDatabase field indexes through the extractors production registers
// (captured from RegisterMysqlDatabaseIndexes). The fake client serialises
// every object it returns, which under -race makes a 20k-case property test
// cost a minute; this one deep-copies. Lists come back in a shuffled order,
// so nothing can lean on the order the cache happens to use. Only Get and
// List are implemented: anything else hits the nil embedded Client.
type arbMemClient struct {
	client.Client
	rng     *rand.Rand
	mdbs    map[types.NamespacedName]*v1beta1.MysqlDatabase
	secrets map[types.NamespacedName]*corev1.Secret
	index   map[string]client.IndexerFunc
	lists   int
}

type arbIndexCapture map[string]client.IndexerFunc

func (c arbIndexCapture) IndexField(_ context.Context, obj client.Object, field string, fn client.IndexerFunc) error {
	if _, ok := obj.(*v1beta1.MysqlDatabase); ok {
		c[field] = fn
	}
	return nil
}

func newArbMemClient(rng *rand.Rand, world []*v1beta1.MysqlDatabase) *arbMemClient {
	idx := arbIndexCapture{}
	if err := RegisterMysqlDatabaseIndexes(context.Background(), idx); err != nil {
		panic(err)
	}
	c := &arbMemClient{rng: rng, mdbs: map[types.NamespacedName]*v1beta1.MysqlDatabase{},
		secrets: map[types.NamespacedName]*corev1.Secret{}, index: idx}
	for _, m := range world {
		c.put(m)
	}
	for _, o := range arbSecretObjects() {
		s := o.(*corev1.Secret)
		c.secrets[client.ObjectKeyFromObject(s)] = s
	}
	return c
}

func (c *arbMemClient) put(m *v1beta1.MysqlDatabase) {
	c.mdbs[client.ObjectKeyFromObject(m)] = m.DeepCopy()
}

func (c *arbMemClient) remove(m *v1beta1.MysqlDatabase) {
	delete(c.mdbs, client.ObjectKeyFromObject(m))
}

func (c *arbMemClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	switch o := obj.(type) {
	case *corev1.Secret:
		if key.Name == arbBrokenSecret {
			return errArbBrokenSecret
		}
		s, ok := c.secrets[key]
		if !ok {
			return apierrors.NewNotFound(corev1.Resource("secrets"), key.Name)
		}
		s.DeepCopyInto(o)
		return nil
	case *v1beta1.MysqlDatabase:
		m, ok := c.mdbs[key]
		if !ok {
			return apierrors.NewNotFound(v1beta1.GroupVersion.WithResource("mysqldatabases").GroupResource(), key.Name)
		}
		m.DeepCopyInto(o)
		return nil
	}
	return fmt.Errorf("arbMemClient: unsupported Get of %T", obj)
}

func (c *arbMemClient) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	out, ok := list.(*v1beta1.MysqlDatabaseList)
	if !ok {
		return fmt.Errorf("arbMemClient: unsupported List of %T", list)
	}
	c.lists++
	lo := (&client.ListOptions{}).ApplyOptions(opts)
	var field, value string
	if lo.FieldSelector != nil && !lo.FieldSelector.Empty() {
		reqs := lo.FieldSelector.Requirements()
		if len(reqs) != 1 {
			return fmt.Errorf("arbMemClient: %d field requirements; the cache serves exactly one from an index", len(reqs))
		}
		field, value = reqs[0].Field, reqs[0].Value
		if _, ok := c.index[field]; !ok {
			return fmt.Errorf("arbMemClient: no index %q registered", field)
		}
	}
	out.Items = nil
	for key, m := range c.mdbs {
		if lo.Namespace != "" && key.Namespace != lo.Namespace {
			continue
		}
		if field != "" && !slices.Contains(c.index[field](m), value) {
			continue
		}
		out.Items = append(out.Items, *m.DeepCopy())
	}
	c.rng.Shuffle(len(out.Items), func(i, j int) { out.Items[i], out.Items[j] = out.Items[j], out.Items[i] })
	return nil
}
