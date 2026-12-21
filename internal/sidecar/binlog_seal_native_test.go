package sidecar

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

func TestPITRNativeBinlogSeal(t *testing.T) {
	if os.Getenv("BLOODRAVEN_PITR_NATIVE_TEST") != "1" {
		t.Skip("set BLOODRAVEN_PITR_NATIVE_TEST=1 (needs docker and the mysql:9.7 image)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	srv := startEncNativeServer(t, docker, true)
	store := newTailStore()
	a := newTestArchiver(&PITRConfig{
		BinlogDir: srv.dataDir, BinlogIndex: "mysql-bin.index", ManifestPrefix: "binlogs",
		PollInterval: time.Hour, KeyringFile: filepath.Join(srv.keyringDir, "keyring"),
	}, "iad", srv.live, store, slog.Default())
	a.roleTick(ctx)
	a.scanAndArchive(ctx)

	active, err := a.BinlogSealEvidence(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if age := time.Since(active.OpenedAt); age < 0 || age > time.Minute {
		t.Fatalf("initial active binlog age %s", age)
	}
	if _, err := a.BinlogSealEvidence(ctx, active.File, active.FileToken); err == nil {
		t.Fatal("active file was accepted as sealed")
	}
	checker, err := mysql.NewChecker(srv.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer checker.Close()
	sealer := checker.(interface {
		SealBinaryLog(context.Context, string, string) error
	})
	// Separate the two opening events by more than MySQL's one-second
	// event timestamp resolution, with no user writes to the active log.
	time.Sleep(1100 * time.Millisecond)
	if err := sealer.SealBinaryLog(ctx, active.ServerUUID, active.File); err != nil {
		t.Fatal(err)
	}
	next, err := a.BinlogSealEvidence(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if next.File == active.File || !next.OpenedAt.After(active.OpenedAt) {
		t.Fatalf("new file and opening time did not advance: before %+v, after %+v", active, next)
	}
	if err := sealer.SealBinaryLog(ctx, active.ServerUUID, active.File); err == nil {
		t.Fatal("SQL accepted an obsolete active file")
	}
	if _, err := a.BinlogSealEvidence(ctx, active.File, active.FileToken); err == nil {
		t.Fatal("local rotation alone produced a valid archive receipt")
	}
	a.roleTick(ctx)
	a.scanAndArchive(ctx)
	got, err := a.BinlogSealEvidence(ctx, active.File, active.FileToken)
	if err != nil {
		t.Fatal(err)
	}
	if got.File != active.File || got.ContentID == "" || got.LastEventTime.IsZero() {
		t.Fatalf("incomplete seal evidence: %+v", got)
	}
	if _, err := a.BinlogSealEvidence(ctx, active.File, next.FileToken); err == nil {
		t.Fatal("accepted a token for a different incarnation")
	}
	key, err := ArchiveEntryKey("binlogs", "iad", ManifestEntry{Name: got.File, ID: got.ContentID})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := a.BinlogSealEvidence(ctx, active.File, active.FileToken); err == nil {
		t.Fatal("accepted a manifest row with a missing archive object")
	}
}
