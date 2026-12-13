package controller

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

const (
	sealTestID   = "01900000-0000-7000-8000-000000000001"
	sealTestNext = "01900000-0000-7000-8000-000000000002"
)

type sealTestSite struct {
	active    mysql.BinlogSealEvidence
	archived  *mysql.BinlogSealEvidence
	rotations int
	rotateErr error
}

func (s *sealTestSite) GetBinlogSealEvidence(_ context.Context, name, _ string) (*mysql.BinlogSealEvidence, error) {
	if name == "" {
		return &s.active, nil
	}
	return s.archived, nil
}

func (s *sealTestSite) SealBinaryLog(_ context.Context, uuid, name string) error {
	if uuid != s.active.ServerUUID || name != s.active.File {
		return errors.New("wrong SQL target")
	}
	s.rotations++
	return s.rotateErr
}

func TestBinlogSealWorker(t *testing.T) {
	cases := []struct {
		name string
		want string
		edit func(*v1beta1.MysqlFailoverGroup, *sealTestSite)
	}{
		{name: "exact file succeeds after worker replacement", want: sealSucceeded},
		{name: "wrong file stays pending", want: sealArchiving, edit: func(_ *v1beta1.MysqlFailoverGroup, s *sealTestSite) { s.archived.File = "binlog.000002" }},
		{name: "wrong archive stays pending", want: sealArchiving, edit: func(_ *v1beta1.MysqlFailoverGroup, s *sealTestSite) { s.archived.Archive.ArchiveID = "other" }},
		{name: "missing object proof stays pending", want: sealArchiving, edit: func(_ *v1beta1.MysqlFailoverGroup, s *sealTestSite) { s.archived.ContentID = "" }},
		{name: "topology generation changed", want: sealFailed, edit: func(fg *v1beta1.MysqlFailoverGroup, _ *sealTestSite) { fg.Status.TopologyGeneration++ }},
		{name: "same-site promotion fails", want: sealFailed, edit: func(fg *v1beta1.MysqlFailoverGroup, _ *sealTestSite) {
			// A promotion back onto the same site leaves topologyGeneration unchanged.
			now := metav1.Now()
			fg.Status.SetLastFailover(&now, fg.Status.ActiveSite, "")
			fg.Status.SetLastFailoverSequence(1)
		}},
		{name: "ambiguous interrupted SQL fails", want: sealFailed, edit: func(fg *v1beta1.MysqlFailoverGroup, _ *sealTestSite) {
			fg.Status.BinlogSeal.Request.Phase = sealRotating
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now()
			w, site := newSealTestWorker(t, now, sealTestID)
			if err := w.step(ctx, now); err != nil {
				t.Fatal(err)
			}
			if err := w.step(ctx, now); err != nil {
				t.Fatal(err)
			}
			fg, err := w.read(ctx)
			if err != nil || fg.Status.BinlogSeal.Request.Phase != sealArchiving || site.rotations != 1 {
				t.Fatalf("first rotation: group=%+v rotations=%d err=%v", fg, site.rotations, err)
			}
			// A new worker gets all request state from the API.
			restarted := *w
			archive := site.active
			archive.ContentID = strings.Repeat("a", 64)
			archive.LastEventTime = now.Add(-time.Hour)
			site.archived = &archive
			if tc.edit != nil {
				tc.edit(fg, site)
				if err := w.runner.client.Status().Update(ctx, fg); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := restarted.step(ctx, now); err != nil {
					t.Fatal(err)
				}
			}
			got, err := restarted.read(ctx)
			if err != nil {
				t.Fatal(err)
			}
			req := got.Status.BinlogSeal.Request
			if req.Phase != tc.want || site.rotations != 1 {
				t.Fatalf("request=%+v rotations=%d, want %s and one rotation", req, site.rotations, tc.want)
			}
			if req.Phase == sealSucceeded && (req.ContentID != archive.ContentID || !req.LastEventTime.Time.Equal(archive.LastEventTime.Truncate(time.Second))) {
				t.Fatalf("wrong archive receipt %+v", req)
			}
		})
	}
}

func TestPeriodicBinlogSealThrottle(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	w, site := newSealTestWorker(t, now, "")
	if err := w.step(ctx, now); err != nil || site.rotations != 0 {
		t.Fatalf("opted-out group rotated: count=%d err=%v", site.rotations, err)
	}
	cur, err := w.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cur.Spec.Backup.PITR.MaxBinlogAge = &metav1.Duration{Duration: time.Minute}
	if err := w.runner.client.Update(ctx, cur); err != nil {
		t.Fatal(err)
	}
	site.active.OpenedAt = now.Add(-10 * time.Second)
	if err := w.step(ctx, now); err != nil || site.rotations != 0 {
		t.Fatalf("young file rotated: count=%d err=%v", site.rotations, err)
	}
	if w.due(cur, now) || !w.due(cur, now.Add(time.Minute)) {
		t.Fatal("periodic check did not respect active file age")
	}
	cur.Annotations = map[string]string{v1beta1.BinlogSealAnnotation: sealTestID}
	if !w.due(cur, now) {
		t.Fatal("periodic cache delayed an on-demand seal")
	}
	site.active.OpenedAt = now.Add(-time.Hour)
	site.rotateErr = errors.New("lost acknowledgement")
	if err := w.step(ctx, now); err == nil || site.rotations != 1 {
		t.Fatalf("expected attempted rotation and failure: count=%d err=%v", site.rotations, err)
	}
	restarted := *w
	if err := restarted.step(ctx, now.Add(30*time.Second)); err != nil || site.rotations != 1 {
		t.Fatalf("rotation was retried inside cooldown after restart: count=%d err=%v", site.rotations, err)
	}
	cur, err = restarted.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cur.Status.BinlogSeal.Request != nil || cur.Status.PITR != nil {
		t.Fatal("periodic attempt fabricated a receipt or archive coverage")
	}
	if sealNewID(sealTestID, &v1beta1.BinlogSealRequestStatus{ID: sealTestNext}) {
		t.Fatal("older request accepted")
	}
}

func newSealTestWorker(t *testing.T, now time.Time, request string) (*binlogSealWorker, *sealTestSite) {
	t.Helper()
	fg := pbtGroup(pbtProfile("archive", "orders", ""))
	if request != "" {
		fg.Annotations = map[string]string{v1beta1.BinlogSealAnnotation: request}
	}
	_, dest, ok := activePITRProfile(fg)
	if !ok {
		t.Fatal("fixture needs active archive")
	}
	site := &sealTestSite{active: mysql.BinlogSealEvidence{
		Site: "iad", ServerUUID: "server-uuid", File: "binlog.000001", FileToken: "inode-token", OpenedAt: now.Add(-time.Hour),
		Archive: pitrarchive.ArchiveStatus{State: pitrarchive.StateVerified, ArchiveID: "archive-id", Destination: dest.String(), EncryptionMode: pitrarchive.EncryptionNone},
	}}
	fg.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite: "iad", ObservedGeneration: fg.Generation, TopologyGeneration: 3,
		Sites:      []v1beta1.SiteStatus{{Name: "iad", ServerUUID: site.active.ServerUUID, State: v1beta1.SiteStateWritable}},
		Conditions: []metav1.Condition{{Type: v1beta1.ConditionPITRArchiveBindingReady, ObservedGeneration: fg.Generation, Status: metav1.ConditionTrue}},
		PITRArchiveBindings: []v1beta1.PITRArchiveBinding{{
			Destination: dest.String(), ArchiveID: site.active.Archive.ArchiveID, State: v1beta1.PITRArchiveBindingBound,
			Encryption: v1beta1.PITRArchiveBindingEncryption{Mode: v1beta1.EncryptionMode(site.active.Archive.EncryptionMode)},
		}},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(fg).WithObjects(fg).Build()
	w := &binlogSealWorker{
		runner: &TopologyManagerRunner{client: c, logger: slog.Default()},
		key:    client.ObjectKeyFromObject(fg), uid: fg.UID,
		sites:     map[string]sealSite{"iad": {mysql: site, evidence: site}},
		authority: func(*v1beta1.MysqlFailoverGroup) bool { return true },
	}
	return w, site
}

func TestBinlogSealWaitsAndHandlesClockSkew(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	w, site := newSealTestWorker(t, now, sealTestID)
	w.authority = func(*v1beta1.MysqlFailoverGroup) bool { return false }
	if err := w.step(ctx, now); err != nil {
		t.Fatal(err)
	}
	fg, err := w.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fg.Status.BinlogSeal.Request.Phase != sealPending {
		t.Fatal("transient instability failed the request")
	}
	fg.Status.BinlogSeal.LastAttemptAt = new(metav1.NewTime(now.Add(2 * time.Hour)))
	if err := w.runner.client.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	w.authority = func(*v1beta1.MysqlFailoverGroup) bool { return true }
	if err := w.step(ctx, now); err != nil || site.rotations != 1 {
		t.Fatalf("rotation after leadership change: count=%d err=%v", site.rotations, err)
	}
}

func TestBinlogSealAuthorityLostBeforeSQL(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	w, site := newSealTestWorker(t, now, sealTestID)
	if err := w.step(ctx, now); err != nil {
		t.Fatal(err)
	}
	w.authority = func(fg *v1beta1.MysqlFailoverGroup) bool { return fg.Status.BinlogSeal.Request.Phase != sealRotating }
	if err := w.step(ctx, now); err != nil {
		t.Fatal(err)
	}
	fg, err := w.read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	req := fg.Status.BinlogSeal.Request
	if req.Phase != sealFailed || !strings.Contains(req.Message, "not attempted") || site.rotations != 0 {
		t.Fatalf("request=%+v rotations=%d", req, site.rotations)
	}
}
