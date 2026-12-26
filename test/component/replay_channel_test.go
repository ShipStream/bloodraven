package component

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// The replay channel a restore left runs like a healthy replica's. Status
// reads must not take it for one, and nothing may promote the server or start
// its replication while it is there.
func TestReplayChannelIsNoReplicaAndBlocksPromotion(t *testing.T) {
	const gtid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range []struct {
		name          string
		channel       bool // the server's own replication
		first         bool // the replay is listed first
		wantReplicate bool
	}{
		{name: "replay only"},
		{name: "own channel, replay", channel: true, wantReplicate: true},
		{name: "replay, own channel", channel: true, first: true, wantReplicate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			site := testutil.NewFakeReplica(testutil.FakeReplicaState{
				Configured: tc.channel, IORunning: tc.channel, SQLRunning: tc.channel, SourceHost: "primary-internal",
				ReplayChannel: true, ReplayChannelFirst: tc.first,
				ReadOnly: true, SuperReadOnly: true, ExecutedGtidSet: gtid, RetrievedGtidSet: gtid,
			})
			checker := site.Checker()
			defer checker.Close()
			tm := controller.NewTopologyManager(controller.TopologyConfig{
				Name: "lion", FailureThreshold: 1, RecoveryThreshold: 1, ReadOnlyMaxLagSeconds: 30,
				Sites: []controller.SiteTopologyConfig{
					{Name: "primary", Role: state.SiteRolePrimaryCandidate, Host: "primary-internal"},
					{Name: "peer", Role: state.SiteRolePrimaryCandidate, Host: "peer-internal"},
				},
			}, []mysql.Checker{&mockMySQL{gtidExecuted: gtid}, checker}, controller.NewFailoverController(logger), nil, nil,
				controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"}, newMockTainter(), platform.NewHub(logger), nil, logger)
			tm.SetAutoBootstrapSuppressed(true)
			var snap controller.TopologySnapshot
			tm.StatusCallback = func(s controller.TopologySnapshot) { snap = s }
			for range 3 {
				tm.Poll(ctx)
			}
			i := slices.IndexFunc(snap.Sites, func(s controller.SiteSnapshot) bool { return s.Name == "peer" })
			if i < 0 || snap.Sites[i].ReplicationHealthy != tc.wantReplicate {
				t.Fatalf("snapshot = %+v, want replicating %v", snap.Sites, tc.wantReplicate)
			}

			_, err := controller.NewFailoverController(logger).Execute(ctx, checker, nil, "peer")
			if !errors.Is(err, mysql.ErrReplayChannelPresent) {
				t.Fatalf("promotion: err = %v", err)
			}
			if st := site.State(); !st.ReadOnly || !st.SuperReadOnly || !st.ReplayChannel || st.Configured != tc.channel {
				t.Fatalf("the refused promotion changed the server: %+v", st)
			}

			site.Mutate(func(s *testutil.FakeReplicaState) { s.ReplayChannel = false })
			if _, err := controller.NewFailoverController(logger).Execute(ctx, checker, nil, "peer"); err != nil {
				t.Fatalf("promotion without the channel: %v", err)
			}
			if site.State().ReadOnly {
				t.Fatal("not promoted")
			}
		})
	}
}
