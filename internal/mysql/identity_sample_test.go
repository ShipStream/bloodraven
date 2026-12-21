package mysql_test

import (
	"context"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

type identitySampler interface {
	ReadIdentitySample(ctx context.Context) (mysql.GTIDSnapshot, error)
}

// TestReadIdentitySample_UsesNoPrimaryPoolConnection: the topology poll's
// observational sample runs with every connection of the primary pool
// pinned, so a sample in flight never takes a connection a probe or a
// pinned session needs (#324).
func TestReadIdentitySample_UsesNoPrimaryPoolConnection(t *testing.T) {
	r := testutil.NewFakeReplica(testutil.FakeReplicaState{ServerUUID: "uuid1", ExecutedGtidSet: "uuid1:1-100", ReadOnly: true, SuperReadOnly: true})
	c := productionShapedChecker(t, r)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		sess, err := c.PinSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err := c.CheckReadOnly(probeCtx)
	cancel()
	if err == nil {
		t.Fatal("a pooled probe ran although both pooled connections are pinned; the fixture does not exhaust the pool")
	}
	sampler, ok := c.(identitySampler)
	if !ok {
		t.Fatal("the checker does not implement ReadIdentitySample")
	}
	for i := 0; i < 3; i++ {
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		snap, err := sampler.ReadIdentitySample(readCtx)
		cancel()
		if err != nil {
			t.Fatalf("ReadIdentitySample with the pool exhausted: %v", err)
		}
		if snap.ServerUUID != "uuid1" || snap.GtidExecuted != "uuid1:1-100" {
			t.Fatalf("ReadIdentitySample = %+v", snap)
		}
	}
}

// TestReadIdentitySample_AfterClose: a sample after Close fails instead of
// opening a pool nothing closes.
func TestReadIdentitySample_AfterClose(t *testing.T) {
	r := testutil.NewFakeReplica(testutil.FakeReplicaState{ServerUUID: "uuid1", ExecutedGtidSet: "uuid1:1-100"})
	c := productionShapedChecker(t, r)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.(identitySampler).ReadIdentitySample(context.Background()); err == nil {
		t.Fatal("ReadIdentitySample after Close succeeded")
	}
}
