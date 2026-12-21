package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/platform"
	authv1 "k8s.io/api/authentication/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const deployTestPath = "/deploy/v1/groups/orders"

type deployAPIFixture struct {
	api     *deployAPI
	client  client.WithWatch
	reviews *kubefake.Clientset
	group   *v1beta1.MysqlFailoverGroup
	db      *v1beta1.MysqlDatabase
	logs    *bytes.Buffer
	now     time.Time
}

func newDeployAPIFixture(t *testing.T) *deployAPIFixture {
	t.Helper()
	f := &deployAPIFixture{now: time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC), logs: new(bytes.Buffer)}
	f.group = &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: "database-ns", UID: "group-uid"}}
	f.group.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}}
	f.group.Status.ActiveSite = "iad"
	f.group.Status.TopologyGeneration = 7
	f.group.Status.Sites = []v1beta1.SiteStatus{{Name: "iad", State: v1beta1.SiteStateWritable}, {Name: "pdx", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy}}
	f.group.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Healthy", LastTransitionTime: metav1.NewTime(f.now)}}
	f.db = &v1beta1.MysqlDatabase{ObjectMeta: metav1.ObjectMeta{Name: "tenant", Namespace: f.group.Namespace}, Spec: v1beta1.MysqlDatabaseSpec{
		FailoverGroupRef:  v1beta1.LocalFailoverGroupRef{Name: f.group.Name},
		DeploymentClients: []v1beta1.DeploymentClient{{Namespace: "app-ns", ServiceAccount: "deployer"}},
	}}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, authv1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	f.client = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(f.group).WithObjects(f.group, f.db).Build()
	f.reviews = kubefake.NewClientset()
	f.reviews.PrependReactor("create", "tokenreviews", func(action kubetesting.Action) (bool, runtime.Object, error) {
		review := action.(kubetesting.CreateAction).GetObject().(*authv1.TokenReview)
		if review.Spec.Token != "sa-token" {
			return true, &authv1.TokenReview{}, nil
		}
		return true, &authv1.TokenReview{Status: authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{"bloodraven-deploy"}, User: authv1.UserInfo{Username: "system:serviceaccount:app-ns:deployer"}}}, nil
	})
	leases := controller.NewDeploymentLeaseManager(f.client, f.client, nil)
	leases.SetClock(func() time.Time { return f.now })
	f.api = newDeployAPI(f.client, f.reviews.AuthenticationV1().TokenReviews(), leases, func() bool { return true }, slog.New(slog.NewJSONHandler(f.logs, nil)), "")
	f.api.now = func() time.Time { return f.now }
	return f
}

func (f *deployAPIFixture) request(t *testing.T, method, path, body, token string, status int) map[string]any {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer sa-token")
	r.Header.Set("X-Lease-Token", token)
	w := httptest.NewRecorder()
	f.api.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body.String(), status)
	}
	if w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unsafe response headers: %v", w.Header())
	}
	if status == http.StatusNoContent {
		if w.Body.Len() != 0 {
			t.Fatalf("204 body = %q", w.Body.String())
		}
		return nil
	}
	var result map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func (f *deployAPIFixture) grant(t *testing.T, kind, operation, instance string, ttl, status int) map[string]any {
	t.Helper()
	body, err := json.Marshal(map[string]any{"kind": kind, "operationId": operation, "instance": instance, "ttlSeconds": ttl})
	if err != nil {
		t.Fatal(err)
	}
	return f.request(t, "POST", deployTestPath+"/leases", string(body), "", status)
}

func TestDeployAPILeaseLifecycle(t *testing.T) {
	f := newDeployAPIFixture(t)
	first := f.grant(t, "migration", "op1", "tenant", 1, 201)
	if first["kind"] != "migration" || first["operationId"] != "op1" || first["topologyGeneration"] != float64(7) || first["expiresAt"] != f.now.Add(5*time.Second).Format(time.RFC3339) {
		t.Fatalf("grant = %v", first)
	}
	second := f.grant(t, "migration", "op1", "tenant", 999, 200)
	token := second["token"].(string)
	if token == first["token"] || len(token) != 64 || second["expiresAt"] != f.now.Add(120*time.Second).Format(time.RFC3339) {
		t.Fatalf("regrant did not rotate/clamp TTL: %v", second)
	}
	path := deployTestPath + "/leases/migration/op1"
	wrong := f.request(t, "PUT", path, fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, first["token"]), "", 403)
	if wrong["error"] != "token_mismatch" {
		t.Fatal(wrong)
	}
	f.now = f.now.Add(time.Second)
	renew := f.request(t, "PUT", path, fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, token), "", 200)
	if renew["expiresAt"] != f.now.Add(30*time.Second).Format(time.RFC3339) || renew["topologyGeneration"] != float64(7) || len(renew) != 2 {
		t.Fatalf("renew = %v", renew)
	}
	hold := f.grant(t, "failover-hold", "op1", "tenant", 30, 201)
	f.request(t, "PUT", deployTestPath+"/leases/failover-hold/op1", fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, hold["token"]), "", 200)
	conflict := f.grant(t, "migration", "op2", "tenant", 30, 409)
	if conflict["error"] != "held" || conflict["holder"].(map[string]any)["operationId"] != "op1" {
		t.Fatalf("conflict = %v", conflict)
	}
	if len(conflict["holder"].(map[string]any)) != 3 {
		t.Fatalf("unexpected holder fields: %v", conflict)
	}
	snapshot := f.request(t, "GET", deployTestPath, "", "", 200)
	if snapshot["stable"] != true || len(snapshot["leases"].([]any)) != 2 {
		t.Fatalf("snapshot = %v", snapshot)
	}
	for _, bad := range []string{"", "wrong", first["token"].(string)} {
		f.request(t, "DELETE", path, "", bad, 403)
	}
	f.request(t, "DELETE", path, "", token, 204)
	f.request(t, "DELETE", path, "", token, 204)
	f.request(t, "DELETE", path, "", "wrong", 403)
	f.request(t, "PUT", path, fmt.Sprintf(`{"token":%q}`, token), "", 404)
	f.request(t, "DELETE", deployTestPath+"/leases/failover-hold/op1", "", hold["token"].(string), 204)
	f.request(t, "DELETE", deployTestPath+"/leases/migration/never-existed", "", "", 204)

	var stored coordinationv1.LeaseList
	if err := f.client.List(context.Background(), &stored); err != nil {
		t.Fatal(err)
	}
	persisted, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	public, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"sa-token", first["token"].(string), token, hold["token"].(string)} {
		hash := sha256.Sum256([]byte(secret))
		if strings.Contains(f.logs.String(), secret) || strings.Contains(f.logs.String(), hex.EncodeToString(hash[:])) || bytes.Contains(persisted, []byte(secret)) || bytes.Contains(public, []byte(secret)) || bytes.Contains(public, []byte(hex.EncodeToString(hash[:]))) {
			t.Fatal("credentials leaked in logs, durable resources, or snapshot")
		}
	}
}

func TestDeployAPIUnauthorizedMetricsBounded(t *testing.T) {
	f := newDeployAPIFixture(t)
	before := testutil.ToFloat64(metrics.DeployLeaseGrantsTotal.WithLabelValues("", "migration", "unauthorized"))
	for i := range 10 {
		f.request(t, "POST", fmt.Sprintf("/deploy/v1/groups/missing-%d/leases", i), `{"kind":"migration","operationId":"op","instance":"tenant","ttlSeconds":30}`, "", 403)
	}
	after := testutil.ToFloat64(metrics.DeployLeaseGrantsTotal.WithLabelValues("", "migration", "unauthorized"))
	if after-before != 10 {
		t.Fatalf("unauthorized requests must share a bounded group label: %v", after-before)
	}
}

func TestDeployAPIExpiredAndRevoked(t *testing.T) {
	for _, state := range []string{"expired", "OperatorRevoked", "TopologyChanged"} {
		t.Run(state, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			token := f.grant(t, "migration", "op1", "tenant", 5, 201)["token"].(string)
			status, code := 409, "revoked"
			switch state {
			case "expired":
				f.now = f.now.Add(5*time.Second + time.Nanosecond)
				status, code = 404, "not_found"
			case "OperatorRevoked":
				if err := f.api.leases.Revoke(context.Background(), f.group, state); err != nil {
					t.Fatal(err)
				}
			case "TopologyChanged":
				f.group.Status.TopologyGeneration++
				if err := f.client.Status().Update(context.Background(), f.group); err != nil {
					t.Fatal(err)
				}
			}
			path := deployTestPath + "/leases/migration/op1"
			response := f.request(t, "PUT", path, fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, token), "", status)
			if response["error"] != code || (status == 409 && response["reason"] != state) {
				t.Fatal(response)
			}
			f.request(t, "DELETE", path, "", "wrong", 403)
			f.request(t, "DELETE", path, "", token, 204)
			f.request(t, "DELETE", path, "", token, 204)
			if status == 409 {
				f.grant(t, "migration", "op1", "tenant", 30, 409)
			}
		})
	}
}

func TestDeployAPIAuthorizationDoesNotLeakGroupExistence(t *testing.T) {
	for _, mutation := range []string{"service account", "namespace", "group ref", "deleting", "missing database"} {
		t.Run(mutation, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			switch mutation {
			case "service account":
				f.db.Spec.DeploymentClients[0].ServiceAccount = "other"
			case "namespace":
				f.db.Spec.DeploymentClients[0].Namespace = "other"
			case "group ref":
				f.db.Spec.FailoverGroupRef.Name = "other"
			case "deleting":
				f.db.Finalizers = []string{"test/keep"}
			}
			if err := f.client.Update(context.Background(), f.db); err != nil {
				t.Fatal(err)
			}
			if mutation == "deleting" || mutation == "missing database" {
				if err := f.client.Delete(context.Background(), f.db); err != nil {
					t.Fatal(err)
				}
			}
			f.api.reader = interceptor.NewClient(f.client, interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				t.Fatal("unauthorized request looked up group existence")
				return nil
			}})
			for _, group := range []string{"orders", "absent"} {
				path := "/deploy/v1/groups/" + group
				for _, request := range []struct{ method, path, body string }{
					{"GET", path, ""},
					{"POST", path + "/leases", `{"kind":"migration","operationId":"op1","instance":"tenant","ttlSeconds":30}`},
					{"PUT", path + "/leases/migration/op1", `{"token":"wrong"}`},
					{"DELETE", path + "/leases/migration/op1", ""},
				} {
					response := f.request(t, request.method, request.path, request.body, "", 403)
					if !reflect.DeepEqual(response, map[string]any{"error": "forbidden"}) {
						t.Fatalf("existence leak: %v", response)
					}
				}
			}
		})
	}
}

func TestDeployAPIMultipleInstancesAndAmbiguousNamespaces(t *testing.T) {
	f := newDeployAPIFixture(t)
	other := f.db.DeepCopy()
	other.Name, other.ResourceVersion = "aaa-other", ""
	if err := f.client.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	f.request(t, "GET", deployTestPath+"?namespace=attacker", "", "", 200)
	token := f.grant(t, "migration", "op1", "tenant", 30, 201)["token"].(string)
	f.request(t, "PUT", deployTestPath+"/leases/migration/op1", fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, token), "", 200)
	f.request(t, "DELETE", deployTestPath+"/leases/migration/op1", "", token, 204)
	f.grant(t, "migration", "op2", "not-authorized", 30, 403)
	// A database in a namespace without the group cannot make the
	// caller's real group ambiguous (anyone who can create a
	// MysqlDatabase could otherwise block another team's leases).
	other = f.db.DeepCopy()
	other.Namespace, other.ResourceVersion = "ambiguous-ns", ""
	if err := f.client.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	f.request(t, "GET", deployTestPath, "", "", 200)
	token = f.grant(t, "migration", "op1", "tenant", 30, 201)["token"].(string)
	// Two namespaces that both hold the group stay ambiguous.
	otherGroup := f.group.DeepCopy()
	otherGroup.Namespace, otherGroup.ResourceVersion = "ambiguous-ns", ""
	if err := f.client.Create(context.Background(), otherGroup); err != nil {
		t.Fatal(err)
	}
	f.request(t, "GET", deployTestPath, "", "", 403)
	f.grant(t, "migration", "op3", "tenant", 30, 403)
	f.request(t, "PUT", deployTestPath+"/leases/migration/op1", fmt.Sprintf(`{"token":%q}`, token), "", 403)
	f.request(t, "DELETE", deployTestPath+"/leases/migration/op1", "", token, 403)
}

func TestDeployAPITokenReviewFailuresAreNotCached(t *testing.T) {
	for _, name := range []string{"API error", "unauthenticated", "review error", "wrong audience", "empty audience", "non-SA", "bad namespace", "bad SA", "extra components"} {
		t.Run(name, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			f.reviews.PrependReactor("create", "tokenreviews", func(action kubetesting.Action) (bool, runtime.Object, error) {
				review := action.(kubetesting.CreateAction).GetObject().(*authv1.TokenReview)
				if !reflect.DeepEqual(review.Spec.Audiences, []string{"bloodraven-deploy"}) || review.Spec.Token != "sa-token" {
					t.Fatalf("TokenReview spec = %+v", review.Spec)
				}
				status := authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{"bloodraven-deploy"}, User: authv1.UserInfo{Username: "system:serviceaccount:app-ns:deployer"}}
				switch name {
				case "API error":
					return true, nil, errors.New("secret upstream diagnostic")
				case "unauthenticated":
					status.Authenticated = false
				case "review error":
					status.Error = "secret upstream diagnostic"
				case "wrong audience":
					status.Audiences = []string{"kubernetes"}
				case "empty audience":
					status.Audiences = nil
				case "non-SA":
					status.User.Username = "admin"
				case "bad namespace":
					status.User.Username = "system:serviceaccount:BAD:deployer"
				case "bad SA":
					status.User.Username = "system:serviceaccount:app-ns:"
				case "extra components":
					status.User.Username += ":extra"
				}
				return true, &authv1.TokenReview{Status: status}, nil
			})
			for range 2 {
				response := f.request(t, "GET", deployTestPath, "", "", 401)
				if !reflect.DeepEqual(response, map[string]any{"error": "unauthorized"}) {
					t.Fatal(response)
				}
			}
			if len(f.api.tokens) != 0 || len(f.reviews.Actions()) != 2 || strings.Contains(f.logs.String(), "secret upstream") {
				t.Fatal("failed review cached or diagnostic leaked")
			}
		})
	}
}

func TestDeployAPITokenReviewCacheAudienceAndRotation(t *testing.T) {
	f := newDeployAPIFixture(t)
	f.api.audience = "custom-deploy"
	valid := true
	f.reviews.PrependReactor("create", "tokenreviews", func(action kubetesting.Action) (bool, runtime.Object, error) {
		review := action.(kubetesting.CreateAction).GetObject().(*authv1.TokenReview)
		if !reflect.DeepEqual(review.Spec.Audiences, []string{"custom-deploy"}) {
			t.Fatalf("audiences = %v", review.Spec.Audiences)
		}
		return true, &authv1.TokenReview{Status: authv1.TokenReviewStatus{Authenticated: valid, Audiences: []string{"another", "custom-deploy"}, User: authv1.UserInfo{Username: "system:serviceaccount:app-ns:deployer"}}}, nil
	})
	for range 2 {
		f.request(t, "GET", deployTestPath, "", "", 200)
	}
	entry, ok := f.api.tokens[sha256.Sum256([]byte("sa-token"))]
	if !ok || len(f.api.tokens) != 1 || len(f.reviews.Actions()) != 1 || entry.expires.Sub(f.now) <= 0 || entry.expires.Sub(f.now) > 30*time.Second {
		t.Fatalf("positive cache = %+v, reviews = %d", f.api.tokens, len(f.reviews.Actions()))
	}
	if _, ok := f.api.authenticate(context.Background(), "Bearer rotated-sa-token"); !ok || len(f.reviews.Actions()) != 2 {
		t.Fatal("rotated token did not get a fresh review")
	}
	valid = false
	f.now = entry.expires
	for range 2 {
		f.request(t, "GET", deployTestPath, "", "", 401)
	}
	if len(f.reviews.Actions()) != 4 {
		t.Fatal("cache outlived TTL or cached rejection")
	}
	valid = true
	f.request(t, "GET", deployTestPath, "", "", 200)
	if len(f.api.tokens) != 1 {
		t.Fatal("expired entries not pruned on successful review")
	}
	// Authorization is re-read even when the ServiceAccount authentication is cached.
	f.db.Spec.DeploymentClients = nil
	if err := f.client.Update(context.Background(), f.db); err != nil {
		t.Fatal(err)
	}
	f.request(t, "GET", deployTestPath, "", "", 403)
}

func TestDeployAPIAuthenticationHeaders(t *testing.T) {
	for _, header := range []string{"", "Basic sa-token", "Bearer", "Bearer a b", "Bearer " + strings.Repeat("x", 16385), "Bearer invalid"} {
		t.Run(fmt.Sprintf("length-%d-%s", len(header), strings.Fields(header + " empty")[0]), func(t *testing.T) {
			f := newDeployAPIFixture(t)
			r := httptest.NewRequest("GET", deployTestPath, nil)
			r.Header.Set("Authorization", header)
			w := httptest.NewRecorder()
			f.api.ServeHTTP(w, r)
			if w.Code != 401 || w.Body.String() != "{\"error\":\"unauthorized\"}\n" {
				t.Fatalf("response = %d %s", w.Code, w.Body.String())
			}
			if header != "Bearer invalid" && len(f.reviews.Actions()) != 0 {
				t.Fatal("malformed header sent to TokenReview")
			}
		})
	}
	f := newDeployAPIFixture(t)
	if _, ok := f.api.authenticate(context.Background(), "bEaReR sa-token"); !ok {
		t.Fatal("Bearer scheme should be case insensitive")
	}
}

func TestDeployAPIBadRequestsAndMethods(t *testing.T) {
	for _, test := range []struct {
		name, method, path, body, allow string
		status                          int
	}{
		{"empty", "POST", "/leases", "", "", 400},
		{"null", "POST", "/leases", "null", "", 400},
		{"array", "POST", "/leases", "[]", "", 400},
		{"malformed", "POST", "/leases", "{", "", 400},
		{"unknown", "POST", "/leases", `{"surprise":true}`, "", 400},
		{"trailing", "POST", "/leases", `{} {}`, "", 400},
		{"trailing null", "POST", "/leases", `{} null`, "", 400},
		{"bad ttl", "POST", "/leases", `{"ttlSeconds":"30"}`, "", 400},
		{"large", "POST", "/leases", `{"instance":"` + strings.Repeat("a", 4096) + `"}`, "", 413},
		{"large trailing whitespace", "POST", "/leases", `{}` + strings.Repeat(" ", 4096), "", 413},
		{"renew unknown", "PUT", "/leases/migration/op1", `{"unknown":true}`, "", 400},
		{"renew large", "PUT", "/leases/migration/op1", `{"token":"` + strings.Repeat("a", 4096) + `"}`, "", 413},
		{"bad kind", "PUT", "/leases/other/op1", `{}`, "", 400},
		{"long operation", "DELETE", "/leases/migration/" + strings.Repeat("a", 129), "", "", 400},
		{"empty operation", "DELETE", "/leases/migration/", "", "", 400},
		{"group method", "POST", "", "", "GET", 405},
		{"grant method", "GET", "/leases", "", "POST", 405},
		{"renew method", "PATCH", "/leases/migration/op1", "", "PUT, DELETE", 405},
		{"unknown path", "GET", "/unknown", "", "", 404},
		{"extra component", "GET", "/leases/migration/op1/extra", "", "", 404},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			r := httptest.NewRequest(test.method, deployTestPath+test.path, strings.NewReader(test.body))
			r.Header.Set("Authorization", "Bearer sa-token")
			w := httptest.NewRecorder()
			f.api.ServeHTTP(w, r)
			if w.Code != test.status || w.Header().Get("Allow") != test.allow {
				t.Fatalf("response = %d %s Allow=%q, want %d %q", w.Code, w.Body.String(), w.Header().Get("Allow"), test.status, test.allow)
			}
		})
	}
	f := newDeployAPIFixture(t)
	for _, path := range []string{"/deploy/v1", "/deploy/v1/", "/deploy/v1/groups/UPPER", "/deploy/v1/groups/"} {
		f.request(t, "GET", path, "", "", 404)
	}
	for _, test := range []struct{ kind, operation, instance string }{{"other", "op1", "tenant"}, {"migration", "", "tenant"}, {"migration", strings.Repeat("a", 129), "tenant"}, {"migration", "op1", "UPPER"}} {
		f.grant(t, test.kind, test.operation, test.instance, 30, 400)
	}
}

func TestDeployAPILeaderAndReadFailures(t *testing.T) {
	for _, stage := range []string{"follower", "lost leadership", "database list", "group read", "snapshot read"} {
		t.Run(stage, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			checks := 0
			f.api.leader = func() bool {
				checks++
				return stage != "follower" && (stage != "lost leadership" || checks == 1)
			}
			funcs := interceptor.Funcs{}
			if stage == "database list" {
				funcs.List = func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
					return errors.New("secret list diagnostic")
				}
			}
			if stage == "group read" || stage == "snapshot read" {
				funcs.Get = func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return errors.New("secret read diagnostic")
				}
			}
			reader := interceptor.NewClient(f.client, funcs)
			if stage == "snapshot read" {
				f.api.leases = controller.NewDeploymentLeaseManager(f.client, reader, nil)
			} else {
				f.api.reader = reader
			}
			response := f.request(t, "GET", deployTestPath, "", "", 503)
			want := "unavailable"
			if stage == "follower" || stage == "lost leadership" {
				want = "not_leader"
			}
			if !reflect.DeepEqual(response, map[string]any{"error": want}) {
				t.Fatal(response)
			}
			if stage == "follower" && len(f.reviews.Actions()) != 0 {
				t.Fatal("follower performed TokenReview")
			}
		})
	}
}

func TestDeployAPIUnstableAndFreshSnapshot(t *testing.T) {
	for _, runtimePending := range []bool{false, true} {
		t.Run(fmt.Sprint(runtimePending), func(t *testing.T) {
			f := newDeployAPIFixture(t)
			if runtimePending {
				f.api.leases.TopologyPending(client.ObjectKeyFromObject(f.group))
				f.request(t, "GET", deployTestPath, "", "", 423)
			} else {
				f.group.Status.UpdatePhase = "UpdatingReplicas"
				if err := f.client.Status().Update(context.Background(), f.group); err != nil {
					t.Fatal(err)
				}
				response := f.request(t, "GET", deployTestPath, "", "", 200)
				if response["stable"] != false || response["unstableReason"] != "OrderedUpdate" {
					t.Fatal(response)
				}
			}
			response := f.grant(t, "migration", "op1", "tenant", 30, 423)
			if response["error"] != "unstable" || response["retryAfterSeconds"] != float64(1) {
				t.Fatal(response)
			}
		})
	}
	f := newDeployAPIFixture(t)
	stale := f.group.DeepCopy()
	lag := int64(9)
	f.group.Status.ActiveSite = "pdx"
	f.group.Status.TopologyGeneration = 8
	f.group.Status.Sites = []v1beta1.SiteStatus{{Name: "pdx", State: v1beta1.SiteStateWritable}, {Name: "iad", State: v1beta1.SiteStateReadOnly, SecondsBehindSource: &lag, RecoveryState: "Recloning", SourceConvergenceState: v1beta1.SourceConvergencePending}}
	f.group.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse}, {Type: "Degraded", Status: metav1.ConditionTrue, Reason: "ReplicaDown"}, {Type: "RecoveryPending", Status: metav1.ConditionTrue}}
	f.group.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{RunID: "run-1", Revision: 1, Phase: v1beta1.PlannedFailoverPhaseDeferred,
		Admission: &v1beta1.PlannedFailoverAdmission{DeferReason: v1beta1.PlannedFailoverDeferDeploymentHold}}
	f.group.Status.UpdatePhase = "UpdatingReplicas"
	f.group.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded}
	f.group.Status.Dragonfly = &v1beta1.DragonflyStatus{Upgrade: &v1beta1.DragonflyUpgradeStatus{Phase: v1beta1.DragonflyUpgradePhaseSucceeded}}
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	// The first HTTP read is stale; Snapshot must supply both health and leases.
	f.api.reader = interceptor.NewClient(f.client, interceptor.Funcs{Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
		stale.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
		return nil
	}})
	response := f.request(t, "GET", deployTestPath, "", "", 200)
	if response["namespace"] != "database-ns" || response["activeSite"] != "pdx" || response["topologyGeneration"] != float64(8) || response["stable"] != false || response["unstableReason"] != "PlannedFailover" {
		t.Fatalf("stale snapshot returned: %v", response)
	}
	wantHealth := map[string]any{"ready": false, "degradedReason": "ReplicaDown", "replicationRunning": false, "replicationLagSeconds": float64(9), "recoveryPending": true}
	wantOperations := map[string]any{"plannedFailover": map[string]any{"runID": "run-1", "phase": string(v1beta1.PlannedFailoverPhaseDeferred), "outcome": "", "reason": "DeploymentHold"}, "updatePhase": "UpdatingReplicas", "restoreInPlace": string(v1beta1.RestoreInPlaceSucceeded), "dragonflyUpgrade": string(v1beta1.DragonflyUpgradePhaseSucceeded)}
	if !reflect.DeepEqual(response["health"], wantHealth) || !reflect.DeepEqual(response["operations"], wantOperations) {
		t.Fatalf("persisted fields missing: %v", response)
	}
	f.grant(t, "migration", "op1", "tenant", 30, 423)
}

// TestPlannedFailoverOperationProjection pins operations.plannedFailover:
// a reason belongs to the run's current phase (an admission reason is not
// reported after admission), a terminal run reports its result (even an
// empty reason), and a terminal marker naming the run wins over a stale
// live phase. runID and waitReason are optional keys, present only when
// set; waitReason is reported only while the run waits for admission.
func TestPlannedFailoverOperationProjection(t *testing.T) {
	marker := func(runID string, outcome v1beta1.PlannedFailoverOutcome, reason v1beta1.PlannedFailoverReason) map[string]string {
		return map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: controller.TerminalMarker{RunID: runID, Outcome: outcome, Reason: reason}.String()}
	}
	waited := &v1beta1.PlannedFailoverAdmission{WaitReason: v1beta1.PlannedFailoverWaitPeerUnreadable}
	for name, tc := range map[string]struct {
		pf          *v1beta1.PlannedFailoverStatus
		annotations map[string]string
		want        map[string]string
	}{
		"no run": {want: map[string]string{"phase": "", "outcome": "", "reason": ""}},
		"admitting reports its wait reason": {
			pf:   &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseAdmitting, Admission: waited},
			want: map[string]string{"runID": "r1", "phase": "Admitting", "outcome": "", "reason": "PeerUnreadable", "waitReason": "PeerUnreadable"},
		},
		"admitting before a wait is recorded": {
			pf:   &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseAdmitting, Admission: &v1beta1.PlannedFailoverAdmission{}},
			want: map[string]string{"runID": "r1", "phase": "Admitting", "outcome": "", "reason": ""},
		},
		"deferred reports its defer reason": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseDeferred,
				Admission: &v1beta1.PlannedFailoverAdmission{DeferReason: v1beta1.PlannedFailoverDeferCooldownActive}},
			want: map[string]string{"runID": "r1", "phase": "Deferred", "outcome": "", "reason": "CooldownActive"},
		},
		"deferred with a refused admission reservation reports both": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseDeferred,
				Admission: &v1beta1.PlannedFailoverAdmission{DeferReason: v1beta1.PlannedFailoverDeferDeploymentHold, WaitReason: v1beta1.PlannedFailoverWaitUpdateInFlight}},
			want: map[string]string{"runID": "r1", "phase": "Deferred", "outcome": "", "reason": "DeploymentHold", "waitReason": "UpdateInFlight"},
		},
		"a live phase drops the admission reason": {
			pf:   &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseWaitingForLag, Admission: waited},
			want: map[string]string{"runID": "r1", "phase": "WaitingForLag", "outcome": "", "reason": ""},
		},
		"succeeded with an empty reason is not the admission reason": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseSucceeded, Admission: waited,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded}},
			want: map[string]string{"runID": "r1", "phase": "Succeeded", "outcome": "Succeeded", "reason": ""},
		},
		"failed reports its result reason": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseFailed, Admission: waited,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeRolledBack, Reason: v1beta1.PlannedFailoverReasonLagTimeout}},
			want: map[string]string{"runID": "r1", "phase": "Failed", "outcome": "RolledBack", "reason": "LagTimeout"},
		},
		"a matching marker ends a live-looking run": {
			pf:          &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhaseAdmitting, Admission: waited},
			annotations: marker("r1", v1beta1.PlannedFailoverOutcomeNotStarted, v1beta1.PlannedFailoverReasonStatusStalled),
			want:        map[string]string{"runID": "r1", "phase": "Failed", "outcome": "NotStarted", "reason": "StatusStalled"},
		},
		"a matching success marker": {
			pf:          &v1beta1.PlannedFailoverStatus{RunID: "r1", Phase: v1beta1.PlannedFailoverPhasePublishing},
			annotations: marker("r1", v1beta1.PlannedFailoverOutcomeSucceeded, ""),
			want:        map[string]string{"runID": "r1", "phase": "Succeeded", "outcome": "Succeeded", "reason": ""},
		},
		"another run's marker is ignored": {
			pf:          &v1beta1.PlannedFailoverStatus{RunID: "r2", Phase: v1beta1.PlannedFailoverPhaseWaitingForLag},
			annotations: marker("r1", v1beta1.PlannedFailoverOutcomeRolledBack, v1beta1.PlannedFailoverReasonLagTimeout),
			want:        map[string]string{"runID": "r2", "phase": "WaitingForLag", "outcome": "", "reason": ""},
		},
		"a block without a runID has no runID key": {
			pf:   &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseFailed},
			want: map[string]string{"phase": "Failed", "outcome": "", "reason": ""},
		},
	} {
		t.Run(name, func(t *testing.T) {
			fg := &v1beta1.MysqlFailoverGroup{}
			fg.Annotations = tc.annotations
			fg.Status.PlannedFailover = tc.pf
			if got := plannedFailoverOperation(fg); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("plannedFailoverOperation = %v; want %v", got, tc.want)
			}
		})
	}
}

// TestPlannedFailoverOperationJSON pins the wire shape of
// operations.plannedFailover: phase, outcome and reason are always present,
// runID and waitReason only when set.
func TestPlannedFailoverOperationJSON(t *testing.T) {
	for name, tc := range map[string]struct {
		pf   *v1beta1.PlannedFailoverStatus
		want string
	}{
		"no run": {want: `{"outcome":"","phase":"","reason":""}`},
		"admitting": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "6f1c2a4e", Phase: v1beta1.PlannedFailoverPhaseAdmitting,
				Admission: &v1beta1.PlannedFailoverAdmission{WaitReason: v1beta1.PlannedFailoverWaitTargetNotReady}},
			want: `{"outcome":"","phase":"Admitting","reason":"TargetNotReady","runID":"6f1c2a4e","waitReason":"TargetNotReady"}`,
		},
		"failed": {
			pf: &v1beta1.PlannedFailoverStatus{RunID: "6f1c2a4e", Phase: v1beta1.PlannedFailoverPhaseFailed,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, Reason: v1beta1.PlannedFailoverReasonForeignWritable}},
			want: `{"outcome":"ManualRecoveryRequired","phase":"Failed","reason":"ForeignWritable","runID":"6f1c2a4e"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			fg := &v1beta1.MysqlFailoverGroup{}
			fg.Status.PlannedFailover = tc.pf
			got, err := json.Marshal(plannedFailoverOperation(fg))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Fatalf("operations.plannedFailover = %s; want %s", got, tc.want)
			}
		})
	}
}

func TestDeployAPITLSMuxLogsAndMetrics(t *testing.T) {
	f := newDeployAPIFixture(t)
	hub := platform.NewHub(f.api.logger)
	runner := controller.NewTopologyManagerRunner(f.client, nil, hub, nil, f.api.logger)
	plain := newAuxMux(runner, hub, f.client)
	for _, path := range []string{"/deploy/v1", "/deploy/v1/", deployTestPath, deployTestPath + "/leases"} {
		w := httptest.NewRecorder()
		plain.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 404 {
			t.Fatalf("plain HTTP exposes deployment route %s: %d", path, w.Code)
		}
	}
	mux := newEscrowMux(f.client, f.api.logger)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", deployTestPath, nil))
	if w.Code != 404 {
		t.Fatal("deployment API enabled without route registration")
	}
	mux.Handle("/deploy/v1/", f.api)
	mux.Handle("/deploy/v1", f.api)
	f.logs.Reset()
	counter := metrics.HTTPRequestsTotal.WithLabelValues("deploy", "grant", "POST", "2xx")
	auxCounter := metrics.HTTPRequestsTotal.WithLabelValues("aux", "grant", "POST", "2xx")
	before, auxBefore := testutil.ToFloat64(counter), testutil.ToFloat64(auxCounter)
	server := httptest.NewTLSServer(mux)
	defer server.Close()
	r, err := http.NewRequest("POST", server.URL+deployTestPath+"/leases", strings.NewReader(`{"kind":"migration","operationId":"op-log","instance":"tenant","ttlSeconds":30}`))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer sa-token")
	response, err := server.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 201 || response.TLS == nil {
		t.Fatalf("TLS response = %v", response.Status)
	}
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	decoder := json.NewDecoder(bytes.NewReader(f.logs.Bytes()))
	if err := decoder.Decode(&record); err != nil {
		t.Fatal(err)
	}
	if decoder.Decode(new(any)) != io.EOF {
		t.Fatalf("double request log: %s", f.logs.String())
	}
	delete(record, "time")
	want := map[string]any{"level": "INFO", "msg": "deploy api", "handler": "grant", "group": "orders", "instance": "tenant", "namespace": "database-ns", "operationId": "op-log", "status": float64(201), "duration_ms": float64(0)}
	if !reflect.DeepEqual(record, want) {
		t.Fatalf("log contract = %v, want %v", record, want)
	}
	if testutil.ToFloat64(counter)-before != 1 || testutil.ToFloat64(auxCounter) != auxBefore {
		t.Fatal("deployment request counted twice or under wrong server label")
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(metrics.HTTPRequestsTotal, metrics.HTTPRequestDurationSeconds)
	scrape := httptest.NewRecorder()
	promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP(scrape, httptest.NewRequest("GET", "/metrics", nil))
	if scrape.Code != 200 {
		t.Fatal(scrape.Code)
	}
	for _, metric := range []string{`bloodraven_http_requests_total{handler="grant",method="POST",server="deploy",status="2xx"}`, `bloodraven_http_request_duration_seconds_count{handler="grant",method="POST",server="deploy"}`} {
		if !strings.Contains(scrape.Body.String(), metric) {
			t.Fatalf("metrics endpoint missing %s", metric)
		}
	}
}

func TestDeployAPIHoldRequiresSameMigrationHolder(t *testing.T) {
	f := newDeployAPIFixture(t)
	f.grant(t, "failover-hold", "op1", "tenant", 30, 403)
	f.grant(t, "migration", "op1", "tenant", 30, 201)
	f.grant(t, "failover-hold", "different-op", "tenant", 30, 403)
	other := f.db.DeepCopy()
	other.Name, other.ResourceVersion = "other", ""
	if err := f.client.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	f.grant(t, "failover-hold", "op1", "other", 30, 403)
	f.grant(t, "failover-hold", "op1", "tenant", 30, 201)
}

func TestDeployAPIRuntimeReservationBlocksRenewAndSnapshot(t *testing.T) {
	for _, pending := range []string{"topology", "planned"} {
		t.Run(pending, func(t *testing.T) {
			f := newDeployAPIFixture(t)
			token := f.grant(t, "migration", "op1", "tenant", 30, 201)["token"].(string)
			if pending == "topology" {
				f.api.leases.TopologyPending(client.ObjectKeyFromObject(f.group))
			} else if _, err := f.api.leases.BeginPlanned(context.Background(), f.group, "OrderedUpdate"); err != nil {
				t.Fatal(err)
			}
			f.request(t, "GET", deployTestPath, "", "", 423)
			path := deployTestPath + "/leases/migration/op1"
			f.request(t, "PUT", path, fmt.Sprintf(`{"token":%q,"ttlSeconds":30}`, token), "", 423)
			f.grant(t, "migration", "op1", "tenant", 30, 423)
			f.request(t, "DELETE", path, "", token, 204)
		})
	}
}

func TestDeployAPISnapshotSurvivesManagerRestart(t *testing.T) {
	f := newDeployAPIFixture(t)
	f.grant(t, "migration", "op1", "tenant", 30, 201)
	f.grant(t, "failover-hold", "op1", "tenant", 30, 201)
	before := f.request(t, "GET", deployTestPath, "", "", 200)
	f.api.leases = controller.NewDeploymentLeaseManager(f.client, f.client, nil)
	f.api.leases.SetClock(func() time.Time { return f.now })
	after := f.request(t, "GET", deployTestPath, "", "", 200)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("restart lost persisted snapshot fields: before=%v after=%v", before, after)
	}
	wantHealth := map[string]any{"ready": true, "degradedReason": "", "replicationRunning": true, "replicationLagSeconds": float64(0), "recoveryPending": false}
	if !reflect.DeepEqual(after["health"], wantHealth) {
		t.Fatalf("stable group health = %v", after["health"])
	}
	for _, raw := range after["leases"].([]any) {
		view := raw.(map[string]any)
		if len(view) != 5 || view["instance"] != "tenant" || view["operationId"] != "op1" || view["topologyGeneration"] != float64(7) || view["expiresAt"] != f.now.Add(30*time.Second).Format(time.RFC3339) {
			t.Fatalf("persisted public lease = %v", view)
		}
	}
}

func TestDeployAPICacheBoundDoesNotEvictValidCredentials(t *testing.T) {
	f := newDeployAPIFixture(t)
	for i := range 1024 {
		f.api.tokens[sha256.Sum256([]byte(fmt.Sprintf("cached-%d", i)))] = deployIdentity{namespace: "app-ns", serviceAccount: "deployer", expires: f.now.Add(time.Second)}
	}
	for range 2 {
		if _, ok := f.api.authenticate(context.Background(), "Bearer sa-token"); !ok {
			t.Fatal("full cache denied valid credentials")
		}
	}
	if len(f.api.tokens) != 1024 || len(f.reviews.Actions()) != 2 {
		t.Fatal("cache exceeded bound or evicted a still-valid entry")
	}
	f.now = f.now.Add(time.Second)
	if _, ok := f.api.authenticate(context.Background(), "Bearer sa-token"); !ok || len(f.api.tokens) != 1 {
		t.Fatal("expired cache entries were not reclaimed")
	}
}

func TestDeployAPIConcurrentAuthenticationCache(t *testing.T) {
	f := newDeployAPIFixture(t)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if _, ok := f.api.authenticate(context.Background(), "Bearer sa-token"); !ok {
				t.Error("authentication failed")
			}
		})
	}
	wg.Wait()
	if len(f.api.tokens) != 1 {
		t.Fatalf("cache entries = %d", len(f.api.tokens))
	}
}

// TestDeployGroupResponseReplicationRunning pins health.replicationRunning
// over status.sites[].replication: true exactly when every non-active spec
// site has a status entry that is Healthy or Lagging (a lagging replica
// still replicates; its lag is replicationLagSeconds).
func TestDeployGroupResponseReplicationRunning(t *testing.T) {
	base := func(repl v1beta1.SiteReplicationState) *v1beta1.MysqlFailoverGroup {
		lag := int64(45)
		fg := &v1beta1.MysqlFailoverGroup{}
		fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}}
		fg.Status.ActiveSite = "iad"
		fg.Status.Sites = []v1beta1.SiteStatus{
			{Name: "iad", State: v1beta1.SiteStateWritable, Replication: v1beta1.SiteReplicationNotApplicable},
			{Name: "pdx", State: v1beta1.SiteStateReadOnly, Replication: repl, SecondsBehindSource: &lag},
		}
		return fg
	}
	running := func(fg *v1beta1.MysqlFailoverGroup) (bool, int64) {
		t.Helper()
		health := deployGroupResponse(fg, nil, "", nil)["health"].(map[string]any)
		return health["replicationRunning"].(bool), health["replicationLagSeconds"].(int64)
	}
	for _, tc := range []struct {
		repl v1beta1.SiteReplicationState
		want bool
	}{
		{v1beta1.SiteReplicationHealthy, true},
		{v1beta1.SiteReplicationLagging, true},
		{v1beta1.SiteReplicationBroken, false},
		{v1beta1.SiteReplicationUnknown, false},
		{v1beta1.SiteReplicationNotApplicable, false},
		{"", false},
	} {
		got, lag := running(base(tc.repl))
		if got != tc.want || lag != 45 {
			t.Errorf("replication %q: replicationRunning=%t lag=%d, want %t and 45", tc.repl, got, lag, tc.want)
		}
	}
	// A non-active spec site with no status entry is not replicating, and a
	// status entry for a site no longer in spec is not one that counts.
	missing := base(v1beta1.SiteReplicationHealthy)
	missing.Spec.Sites = append(missing.Spec.Sites, v1beta1.SiteSpec{Name: "dfw", ServerID: 103})
	missing.Status.Sites = append(missing.Status.Sites, v1beta1.SiteStatus{Name: "old", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy})
	if got, _ := running(missing); got {
		t.Error("replicationRunning with a spec site that has no status entry")
	}
}

// TestDeployAPIIgnoresActiveSiteSourceConvergence pins #319 over the HTTP
// path: a follower-era Pending/MutationFailed left on the active site (a
// status an older operator wrote after promoting that follower) neither
// makes the group unstable nor sets health.recoveryPending, and leases are
// granted. The same state on a follower still gates.
func TestDeployAPIIgnoresActiveSiteSourceConvergence(t *testing.T) {
	f := newDeployAPIFixture(t)
	f.group.Status.Sites[0].SourceHost = "mysql-orders-pdx-internal.database-ns.svc.cluster.local"
	f.group.Status.Sites[0].SourceConvergenceState = v1beta1.SourceConvergencePending
	f.group.Status.Sites[0].SourceConvergenceReason = v1beta1.SourceReasonMutationFailed
	f.group.Status.Sites[1].SourceConvergenceState = v1beta1.SourceConvergenceConverged
	f.group.Status.Sites[1].SourceConvergenceReason = v1beta1.SourceReasonDirectSource
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	response := f.request(t, "GET", deployTestPath, "", "", 200)
	if response["stable"] != true || response["unstableReason"] != "" {
		t.Fatalf("active site's source convergence gated the group: %v", response)
	}
	if health := response["health"].(map[string]any); health["recoveryPending"] != false {
		t.Fatalf("active site's source convergence set recoveryPending: %v", health)
	}
	f.grant(t, "migration", "op1", "tenant", 30, 201)

	f.group.Status.Sites[1].SourceConvergenceState = v1beta1.SourceConvergencePending
	f.group.Status.Sites[1].SourceConvergenceReason = v1beta1.SourceReasonMutationFailed
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	response = f.request(t, "GET", deployTestPath, "", "", 200)
	if response["stable"] != false || response["unstableReason"] != v1beta1.UnstableReasonSourceConvergencePending {
		t.Fatalf("follower's Pending did not gate: %v", response)
	}
	if health := response["health"].(map[string]any); health["recoveryPending"] != true {
		t.Fatalf("follower's Pending did not set recoveryPending: %v", health)
	}
	f.grant(t, "migration", "op2", "tenant", 30, 423)
}

// TestDeployAPINonActiveRecovery pins #323 over the HTTP path: a divergent
// old primary awaiting its reclone gates the group by default, and with
// spec.deployment.admitDuringNonActiveRecovery the group is stable, lists
// the site in nonActiveRecovery, keeps health.recoveryPending, and grants
// leases. nonActiveRecovery is an empty list otherwise, never null.
func TestDeployAPINonActiveRecovery(t *testing.T) {
	f := newDeployAPIFixture(t)
	response := f.request(t, "GET", deployTestPath, "", "", 200)
	if got, ok := response["nonActiveRecovery"].([]any); !ok || len(got) != 0 {
		t.Fatalf("healthy group: nonActiveRecovery = %#v, want []", response["nonActiveRecovery"])
	}

	f.group.Status.Sites[0].ServerUUID = "11111111-1111-4111-8111-111111111111"
	pdx := &f.group.Status.Sites[1]
	pdx.LastProbeAnswer = v1beta1.SiteProbeAnswerReadOnly
	pdx.Replication, pdx.RecoveryState, pdx.DivergenceDetectedBy = v1beta1.SiteReplicationBroken, v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorOldPrimaryRecovery
	pdx.DivergentGtid = "3e11fa47-71ca-11e1-9e33-c80aa9429562:46"
	f.group.Status.Conditions = []metav1.Condition{
		{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonReplicationUnhealthy, LastTransitionTime: metav1.NewTime(f.now)},
		{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonDivergentTransactions, LastTransitionTime: metav1.NewTime(f.now)},
		{Type: v1beta1.ConditionRecoveryPending, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonDivergentTransactions, LastTransitionTime: metav1.NewTime(f.now)},
	}
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	response = f.request(t, "GET", deployTestPath, "", "", 200)
	if response["stable"] != false || response["unstableReason"] != v1beta1.ReasonDivergentTransactions {
		t.Fatalf("policy off: %v", response)
	}
	if got, ok := response["nonActiveRecovery"].([]any); !ok || len(got) != 0 {
		t.Fatalf("policy off: nonActiveRecovery = %#v, want []", response["nonActiveRecovery"])
	}
	f.grant(t, "migration", "op1", "tenant", 30, 423)

	f.group.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	if err := f.client.Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	// The waiver needs the operator's attribution (status.topologyProblems)
	// for the generation that turned the policy on.
	response = f.request(t, "GET", deployTestPath, "", "", 200)
	if response["stable"] != false || response["unstableReason"] != v1beta1.ReasonDivergentTransactions {
		t.Fatalf("policy on, no attribution: %v", response)
	}
	controller.StampTopologyProblemsForTest(f.group,
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonDivergentTransactions, Site: "pdx"},
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionRecoveryPending, Reason: v1beta1.ReasonDivergentTransactions, Site: "pdx"})
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	response = f.request(t, "GET", deployTestPath, "", "", 200)
	if response["stable"] != true || response["unstableReason"] != "" {
		t.Fatalf("policy on: %v", response)
	}
	want := []any{map[string]any{"site": "pdx", "reason": string(v1beta1.RecoveryStateBlocked)}}
	if !reflect.DeepEqual(response["nonActiveRecovery"], want) {
		t.Fatalf("policy on: nonActiveRecovery = %#v, want %#v", response["nonActiveRecovery"], want)
	}
	if health := response["health"].(map[string]any); health["recoveryPending"] != true || health["replicationRunning"] != false {
		t.Fatalf("policy on: health hides the recovery: %v", health)
	}
	f.grant(t, "migration", "op1", "tenant", 30, 201)

	// An unreachable replica is waived too. health.recoveryPending keeps
	// its narrower meaning and is false: nonActiveRecovery is the signal.
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.group), f.group); err != nil {
		t.Fatal(err)
	}
	pdx = &f.group.Status.Sites[1]
	pdx.State, pdx.Replication, pdx.RecoveryState, pdx.DivergenceDetectedBy, pdx.DivergentGtid = v1beta1.SiteStateUnreachable, v1beta1.SiteReplicationUnknown, "", "", ""
	f.group.Status.Conditions = []metav1.Condition{
		{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy, LastTransitionTime: metav1.NewTime(f.now)},
		{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonSiteUnhealthy, LastTransitionTime: metav1.NewTime(f.now)},
	}
	controller.StampTopologyProblemsForTest(f.group, v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonSiteUnhealthy, Site: "pdx"})
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	response = f.request(t, "GET", deployTestPath, "", "", 200)
	want = []any{map[string]any{"site": "pdx", "reason": v1beta1.UnstableReasonSiteNotReady}}
	if response["stable"] != true || !reflect.DeepEqual(response["nonActiveRecovery"], want) {
		t.Fatalf("unreachable replica: %v", response)
	}
	if health := response["health"].(map[string]any); health["recoveryPending"] != false || health["replicationRunning"] != false || health["degradedReason"] != v1beta1.ReasonSiteUnhealthy {
		t.Fatalf("unreachable replica: health = %v, want recoveryPending false with the outage in replicationRunning and degradedReason", health)
	}
}

// TestDeployAPIActiveSiteObservation pins #324: the group GET reports the
// active site's server_uuid and executed set, from the topology manager's
// latest poll when it names the same site as status.activeSite and from
// status.sites[] otherwise, never another site's.
func TestDeployAPIActiveSiteObservation(t *testing.T) {
	f := newDeployAPIFixture(t)
	seen := metav1.NewTime(time.Date(2026, 9, 9, 11, 59, 58, 0, time.UTC))
	f.group.Status.Sites[0].ServerUUID = "uuid-iad"
	f.group.Status.Sites[0].GtidExecuted = "uuid-iad:1-10"
	f.group.Status.Sites[0].LastSeenTime = &seen
	f.group.Status.Sites[1].ServerUUID = "uuid-pdx"
	f.group.Status.Sites[1].GtidExecuted = "uuid-iad:1-9"
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	observation := func() map[string]any {
		t.Helper()
		return f.request(t, "GET", deployTestPath, "", "", 200)["activeSiteObservation"].(map[string]any)
	}
	want := func(got map[string]any, uuid, gtid, at string) {
		t.Helper()
		if got["serverUUID"] != uuid || got["gtidExecuted"] != gtid || got["observedAt"] != at || len(got) != 3 {
			t.Fatalf("activeSiteObservation = %v, want serverUUID %q gtidExecuted %q observedAt %q", got, uuid, gtid, at)
		}
	}

	// No topology manager: status.sites[], at its lastSeenTime.
	want(observation(), "uuid-iad", "uuid-iad:1-10", "2026-09-09T11:59:58Z")

	sampledAt := time.Date(2026, 9, 9, 11, 59, 59, 500_000_000, time.UTC)
	live := controller.ActiveSiteSample{Site: "iad", ServerUUID: "uuid-iad", GtidExecuted: "uuid-iad:1-12", ObservedAt: sampledAt}
	var gotKey types.NamespacedName
	f.api.activeSample = func(nn types.NamespacedName) (controller.ActiveSiteSample, bool) {
		gotKey = nn
		return live, true
	}
	want(observation(), "uuid-iad", "uuid-iad:1-12", "2026-09-09T11:59:59.5Z")
	if gotKey != (types.NamespacedName{Namespace: "database-ns", Name: "orders"}) {
		t.Fatalf("sample asked for %v", gotKey)
	}

	// A read that found an empty set (no transaction yet) is a read: it
	// has an observedAt. From status, an empty set cannot be told from a
	// site that was not read, so it has none (below).
	live.GtidExecuted = ""
	want(observation(), "uuid-iad", "", "2026-09-09T11:59:59.5Z")
	live.GtidExecuted = "uuid-iad:1-12"

	// The manager names another site than status: status wins.
	live.Site = "pdx"
	want(observation(), "uuid-iad", "uuid-iad:1-10", "2026-09-09T11:59:58Z")

	// No set in status: no set and no time, the server_uuid stays.
	f.api.activeSample = nil
	f.group.Status.Sites[0].GtidExecuted = ""
	if err := f.client.Status().Update(context.Background(), f.group); err != nil {
		t.Fatal(err)
	}
	want(observation(), "uuid-iad", "", "")
}

func TestActiveSiteObservationWithoutActiveSite(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{}
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: "iad", ServerUUID: "u", GtidExecuted: "u:1"}}
	got := activeSiteObservation(fg, &controller.ActiveSiteSample{Site: "iad", ServerUUID: "u", GtidExecuted: "u:1-2", ObservedAt: time.Now()})
	if got["serverUUID"] != "" || got["gtidExecuted"] != "" || got["observedAt"] != "" {
		t.Fatalf("activeSiteObservation without an active site = %v", got)
	}
}
