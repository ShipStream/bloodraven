package component

import (
	"context"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Issue #373: status.databaseCreatedTime is a time by which the schema
// MySQL holds existed, observed when this CR's CREATE DATABASE IF NOT EXISTS
// of a schema verified absent returned success. It is never before the
// schema existed, survives re-applies that find the schema, is withdrawn
// when the schema is found missing (it describes the current schema, not
// the first one), and stays absent (unknown) when it cannot be known.

// dropDatabase removes a schema behind the reconciler's back (a manual DROP,
// or a restore of a dump without it).
func (s *fakeSQLServer) dropDatabase(name string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	delete(s.Databases, name)
}

func (h *mdbHarness) setCreatedTime(t *metav1.Time) {
	h.t.Helper()
	mdb := h.get()
	mdb.Status.DatabaseCreatedTime = t
	if err := h.client.Status().Update(context.Background(), mdb); err != nil {
		h.t.Fatalf("set databaseCreatedTime: %v", err)
	}
}

func (h *mdbHarness) setActiveSite(site string) {
	h.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: mdbGroupName}, &fg); err != nil {
		h.t.Fatalf("get failover group: %v", err)
	}
	// Published as the operator's poll would after a promotion: the next
	// topology generation, the site Writable with the identity of the
	// server that answers there (single-server mode: always h.server).
	fg.Status.ActiveSite = site
	fg.Status.TopologyGeneration++
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: site, State: v1beta1.SiteStateWritable, ServerUUID: h.server.ServerUUID}}
	if err := h.client.Status().Update(context.Background(), &fg); err != nil {
		h.t.Fatalf("update failover group status: %v", err)
	}
}

func TestMysqlDatabaseCreatedTimeStampedOnCreate(t *testing.T) {
	h := newMdbHarness(t, mdbCR(), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret())
	h.server.PartialRevokes = true
	before := time.Now()
	h.reconcile()
	after := time.Now()
	mdb := h.requireReady()
	got := mdb.Status.DatabaseCreatedTime
	if got == nil {
		t.Fatal("no databaseCreatedTime after CREATE DATABASE")
	}
	// Rounded up to a whole second: never before the statement returned,
	// and at most one second after the reconcile.
	if got.Nanosecond() != 0 || got.Before(&metav1.Time{Time: before.Truncate(time.Second)}) || got.After(after.Add(time.Second)) {
		t.Fatalf("databaseCreatedTime %s outside [%s, %s+1s]", got, before, after)
	}

	// A failover leads to a verification that finds the schema; the
	// recorded time is kept.
	old := metav1.NewTime(time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC))
	h.setCreatedTime(&old)
	h.setActiveSite("dc2")
	h.reconcile()
	if mdb := h.requireReady(); mdb.Status.DatabaseCreatedTime == nil || !mdb.Status.DatabaseCreatedTime.Equal(&old) {
		t.Fatalf("re-apply moved databaseCreatedTime to %v", mdb.Status.DatabaseCreatedTime)
	}
	if mdb := h.get(); mdb.Status.ActiveSite != "dc2" {
		t.Fatalf("test premise broken: not verified on the new site (active site %q)", mdb.Status.ActiveSite)
	}

	// The schema vanished: the re-apply re-creates it and records the new
	// creation, never the old time.
	h.server.dropDatabase(mdbDatabase)
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
	h.reconcile()
	mdb = h.requireReady()
	if _, ok := h.server.database(mdbDatabase); !ok {
		t.Fatal("test premise broken: schema not re-created")
	}
	if c := mdb.Status.DatabaseCreatedTime; c == nil || c.Equal(&old) || c.Before(&metav1.Time{Time: before.Truncate(time.Second)}) {
		t.Fatalf("databaseCreatedTime after re-creation = %v", c)
	}
}

// A CREATE DATABASE whose outcome is ambiguous (the connection broke) may
// have created the schema at an unknown time: the field stays absent, and
// the next apply, which finds the schema, does not invent one.
func TestMysqlDatabaseCreatedTimeUnknownAfterAmbiguousCreate(t *testing.T) {
	h := newMdbHarness(t, mdbCR(), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret())
	h.server.PartialRevokes = true
	h.server.failStatements("CREATE DATABASE", mysqldriver.ErrInvalidConn, true)
	h.reconcile()
	mdb := h.get()
	if mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending || !mdb.Status.DatabaseCreated {
		t.Fatalf("phase %q created %v, want Pending with the write-ahead record", mdb.Status.Phase, mdb.Status.DatabaseCreated)
	}
	if _, ok := h.server.database(mdbDatabase); !ok {
		t.Fatal("test premise broken: the ambiguous CREATE was not applied")
	}
	if mdb.Status.DatabaseCreatedTime != nil {
		t.Fatalf("databaseCreatedTime %s for an ambiguous CREATE", mdb.Status.DatabaseCreatedTime)
	}
	h.server.clearFaults()
	h.reconcile()
	if mdb := h.requireReady(); mdb.Status.DatabaseCreatedTime != nil {
		t.Fatalf("databaseCreatedTime %s invented for a schema found in place", mdb.Status.DatabaseCreatedTime)
	}
}

// A refused CREATE DATABASE created nothing; a stale time from an earlier
// incarnation of the schema is withdrawn as soon as the schema is found
// missing.
func TestMysqlDatabaseCreatedTimeWithdrawnWhenSchemaMissing(t *testing.T) {
	h := newMdbHarness(t, mdbCR(), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret())
	h.server.PartialRevokes = true
	h.reconcile()
	h.requireReady()
	h.server.dropDatabase(mdbDatabase)
	h.server.failStatements("CREATE DATABASE",
		&mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option"}, false)
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
	h.reconcile()
	if mdb := h.get(); mdb.Status.Phase == v1beta1.MysqlDatabasePhaseReady || mdb.Status.DatabaseCreatedTime != nil {
		t.Fatalf("phase %q databaseCreatedTime %v with the schema missing", mdb.Status.Phase, mdb.Status.DatabaseCreatedTime)
	}
}

// A CREATE DATABASE that succeeded is recorded even when a later statement
// of the same apply fails, so the retry, which finds the schema in place,
// still knows when it was created.
func TestMysqlDatabaseCreatedTimeSurvivesLaterFailure(t *testing.T) {
	h := newMdbHarness(t, mdbCR(), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret())
	h.server.PartialRevokes = true
	h.server.failStatements("CREATE USER IF NOT EXISTS '"+mdbOwnerUser+"'",
		&mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option"}, false)
	h.reconcile()
	mdb := h.get()
	if mdb.Status.Phase == v1beta1.MysqlDatabasePhaseReady || mdb.Status.DatabaseCreatedTime == nil {
		t.Fatalf("phase %q databaseCreatedTime %v after CREATE DATABASE succeeded", mdb.Status.Phase, mdb.Status.DatabaseCreatedTime)
	}
	first := *mdb.Status.DatabaseCreatedTime
	h.server.clearFaults()
	h.reconcile()
	if mdb := h.requireReady(); mdb.Status.DatabaseCreatedTime == nil || !mdb.Status.DatabaseCreatedTime.Equal(&first) {
		t.Fatalf("databaseCreatedTime %v, want %s kept", mdb.Status.DatabaseCreatedTime, first)
	}
}

// The time is an observation, not proof of authorship: another client can
// create the schema between the apply's absence check and its CREATE
// DATABASE IF NOT EXISTS, which then succeeds without creating anything.
// The recorded time is still one by which the schema existed, which is all
// the field promises; the schema the other client made is the one kept.
func TestMysqlDatabaseCreatedTimeIsAnObservationUnderAConcurrentCreate(t *testing.T) {
	h := newMdbHarness(t, mdbCR(), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret())
	h.server.PartialRevokes = true
	var existedAt time.Time
	h.server.Mu.Lock()
	h.server.StatementFault = func(stmt string) (bool, error) {
		if strings.HasPrefix(stmt, "CREATE DATABASE") && existedAt.IsZero() {
			// The concurrent creator wins the race, with its own charset.
			h.server.Mu.Lock()
			h.server.Databases[mdbDatabase] = "latin1/latin1_swedish_ci"
			h.server.Mu.Unlock()
			existedAt = time.Now()
		}
		return false, nil
	}
	h.server.Mu.Unlock()
	h.reconcile()
	mdb := h.requireReady()
	if existedAt.IsZero() {
		t.Fatal("test premise broken: CREATE DATABASE never ran")
	}
	got := mdb.Status.DatabaseCreatedTime
	if got == nil {
		t.Fatal("no databaseCreatedTime after CREATE DATABASE IF NOT EXISTS returned success")
	}
	// The schema existed (by the other client's hand) no later than the
	// recorded time.
	if got.Time.Before(existedAt.Truncate(time.Second)) {
		t.Fatalf("databaseCreatedTime %s is before the schema existed (%s)", got, existedAt)
	}
	creates := 0
	for _, stmt := range h.server.statementsSince(0) {
		if strings.HasPrefix(stmt, "CREATE DATABASE") {
			creates++
		}
	}
	if creates != 1 {
		t.Fatalf("%d CREATE DATABASE statements, want 1", creates)
	}
}
