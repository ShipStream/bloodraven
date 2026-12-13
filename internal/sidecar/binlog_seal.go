package sidecar

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

func (s *ArchiverSupervisor) BinlogSealEvidence(ctx context.Context, name, token string) (*mysql.BinlogSealEvidence, error) {
	s.mu.Lock()
	a := s.archiver
	s.mu.Unlock()
	if a == nil {
		return nil, fmt.Errorf("archiver unavailable")
	}
	return a.BinlogSealEvidence(ctx, name, token)
}

func (a *BinlogArchiver) BinlogSealEvidence(ctx context.Context, name, token string) (*mysql.BinlogSealEvidence, error) {
	role, ok := a.mysql.(roleProber)
	if !ok || a.session == nil {
		return nil, fmt.Errorf("archive or server identity unavailable")
	}
	obs, err := role.ProbeRole(ctx)
	if err != nil || obs.ReadOnly || obs.ServerUUID == "" {
		return nil, fmt.Errorf("writable server identity unavailable")
	}
	archive := a.session.Status()
	if archive.State != pitrarchive.StateVerified || archive.ArchiveID == "" {
		return nil, fmt.Errorf("archive is unverified")
	}
	if err := a.session.checkSealDescriptor(ctx, archive.ArchiveID); err != nil {
		return nil, err
	}
	entries, err := readBinlogIndex(filepath.Join(a.cfg.BinlogDir, a.cfg.BinlogIndex))
	if err != nil || len(entries) == 0 {
		return nil, fmt.Errorf("binlog index unavailable")
	}
	active := filepath.Base(entries[len(entries)-1])
	if name == "" {
		name = active
	} else if token == "" || !slices.ContainsFunc(entries[:len(entries)-1], func(entry string) bool {
		return filepath.Base(entry) == name
	}) || name == active {
		return nil, fmt.Errorf("requested binlog is not sealed in the local index")
	}
	if !isPlainFileName(name) {
		return nil, fmt.Errorf("invalid binlog name")
	}
	path := filepath.Join(a.cfg.BinlogDir, name)
	f, err := a.binlogs().open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, fileToken, err := sealFileIdentity(ctx, f)
	if err != nil {
		return nil, err
	}
	proof := &mysql.BinlogSealEvidence{
		Site: a.site, ServerUUID: obs.ServerUUID, Archive: archive,
		File: name, FileToken: fileToken, OpenedAt: opened,
	}
	if token == "" {
		return proof, nil
	}
	if fileToken != token {
		return nil, fmt.Errorf("sealed binlog identity changed")
	}
	if err := a.proveSealedFile(ctx, path, f, proof); err != nil {
		return nil, err
	}
	// A large download can outlive a role or archive change. Recheck the
	// server and session before returning evidence to the operator.
	current, err := role.ProbeRole(ctx)
	if err != nil || current.ReadOnly || current.ServerUUID != obs.ServerUUID || a.session.Status() != archive {
		return nil, fmt.Errorf("server or archive changed during seal verification")
	}
	if err := a.session.checkSealDescriptor(ctx, archive.ArchiveID); err != nil {
		return nil, err
	}
	return proof, nil
}

// checkSealDescriptor reads independently of the scan's mutable session
// state and uses the writer's configured source, destination, and key.
func (s *ArchiveSession) checkSealDescriptor(ctx context.Context, archiveID string) error {
	d, _, err := s.loadDescriptor(ctx)
	if err != nil || d == nil || d.ArchiveID != archiveID {
		return fmt.Errorf("archive descriptor changed or is unavailable")
	}
	return pitrarchive.VerifyDescriptor(d, s.expectation(), s.passphrase)
}

func sealFileIdentity(ctx context.Context, f *localBinlog) (time.Time, string, error) {
	var head [4 + replication.EventHeaderSize]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return time.Time{}, "", err
	}
	if string(head[:4]) != string(replication.BinLogFileHeader) || replication.EventType(head[8]) != replication.FORMAT_DESCRIPTION_EVENT {
		return time.Time{}, "", fmt.Errorf("missing binlog format event")
	}
	// The FDE can carry the server start time. Read the opening Previous_gtids
	// event for the age of this file, including on an idle primary.
	formatSize := binary.LittleEndian.Uint32(head[13:17])
	if formatSize < replication.EventHeaderSize || formatSize > 1<<20 {
		return time.Time{}, "", fmt.Errorf("invalid binlog format event size")
	}
	var next [replication.EventHeaderSize]byte
	if _, err := f.ReadAt(next[:], 4+int64(formatSize)); err != nil {
		return time.Time{}, "", err
	}
	if replication.EventType(next[4]) != replication.PREVIOUS_GTIDS_EVENT {
		return time.Time{}, "", fmt.Errorf("missing binlog opening Previous_gtids event")
	}
	stamp := binary.LittleEndian.Uint32(next[:4])
	nextSize := int64(binary.LittleEndian.Uint32(next[9:13]))
	nextOffset := 4 + int64(formatSize)
	if stamp == 0 || nextSize < replication.EventHeaderSize || nextSize > f.Size()-nextOffset {
		return time.Time{}, "", fmt.Errorf("binlog opening event is incomplete")
	}
	identity, err := sealInodeIdentity(f.file)
	if err != nil {
		return time.Time{}, "", err
	}
	hash := sha256.New()
	// Closing the file clears the in-use bit in the FDE flags. Its
	// immutable header and the full Previous_gtids event survive sealing.
	_, _ = hash.Write([]byte(identity))
	_, _ = hash.Write(head[:len(head)-2])
	if _, err := io.CopyN(hash, sealContextReader{ctx, io.NewSectionReader(f, nextOffset, nextSize)}, nextSize); err != nil {
		return time.Time{}, "", err
	}
	return time.Unix(int64(stamp), 0).UTC(), fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func (a *BinlogArchiver) proveSealedFile(ctx context.Context, path string, f *localBinlog, proof *mysql.BinlogSealEvidence) error {
	m, err := LoadManifest(ctx, a.store, a.cfg.ManifestPrefix, a.site)
	if err != nil || m.ArchiveID != proof.Archive.ArchiveID || m.HistoryIntegrity != nil || m.Epoch != nil {
		return fmt.Errorf("verified manifest history unavailable")
	}
	if !slices.ContainsFunc(m.Files, func(e ManifestEntry) bool { return e.Name == proof.File }) {
		return fmt.Errorf("sealed binlog has no published manifest row yet")
	}
	before, err := f.Stat()
	if err != nil {
		return err
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, sealContextReader{ctx, f.NewReader()}); err != nil {
		return err
	}
	digest := fmt.Sprintf("%x", hash.Sum(nil))
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return fmt.Errorf("sealed binlog changed while reading")
	}
	for _, row := range m.Files {
		if row.Name != proof.File || !MatchesBinlogDigest(a.store, row.ID, digest) || row.Size != f.Size() {
			continue
		}
		if slices.ContainsFunc(m.Divergent, func(d ArchiveDivergence) bool { return d.Name == row.Name && (d.ID == "" || d.ID == row.ID) }) ||
			slices.ContainsFunc(m.Quarantined, func(q ArchiveQuarantine) bool { return q.Entry.identity() == row.identity() }) {
			return fmt.Errorf("sealed binlog is divergent or quarantined")
		}
		return a.inspectArchivedBinlog(ctx, row, func(e BinlogEvidence) error {
			if e.Digest != digest {
				return fmt.Errorf("archived bytes differ from the sealed binlog")
			}
			proof.ContentID = row.ID
			proof.LastEventTime = e.Metadata.LastEventTime
			return nil
		})
	}
	return fmt.Errorf("no manifest row for the sealed binlog bytes")
}

type sealContextReader struct {
	ctx context.Context
	io.Reader
}

func (r sealContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
