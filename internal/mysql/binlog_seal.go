package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// BinlogSealEvidence is a sidecar observation of a local active binlog or
// a content-verified archive object matching a specific sealed local file.
type BinlogSealEvidence struct {
	Site          string                    `json:"site"`
	ServerUUID    string                    `json:"serverUUID"`
	Archive       pitrarchive.ArchiveStatus `json:"archive"`
	File          string                    `json:"file"`
	FileToken     string                    `json:"fileToken"`
	OpenedAt      time.Time                 `json:"openedAt"`
	ContentID     string                    `json:"contentID,omitempty"`
	LastEventTime time.Time                 `json:"lastEventTime,omitzero"`
}

// SealBinaryLog rotates only the expected writable server's expected active
// file. Exactly one sequence increment is required to acknowledge the seal.
func (m *checker) SealBinaryLog(ctx context.Context, serverUUID, file string) error {
	if m.oneShot == nil {
		return fmt.Errorf("no one-shot connector configured")
	}
	db := sql.OpenDB(m.oneShot)
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := checkSealServer(ctx, conn, serverUUID); err != nil {
		return err
	}
	before, err := activeBinlogFile(ctx, conn)
	if err != nil {
		return err
	}
	if before != file {
		return fmt.Errorf("active binlog changed before seal")
	}
	if _, err := conn.ExecContext(ctx, "FLUSH BINARY LOGS"); err != nil {
		return err
	}
	after, err := activeBinlogFile(ctx, conn)
	if err != nil {
		return err
	}
	if !immediateBinlogSuccessor(before, after) {
		return fmt.Errorf("ambiguous binlog rotation")
	}
	return checkSealServer(ctx, conn, serverUUID)
}

func checkSealServer(ctx context.Context, conn *sql.Conn, expected string) error {
	var uuid string
	var fenced bool
	err := conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@global.read_only OR @@global.super_read_only OR @@global.offline_mode").Scan(&uuid, &fenced)
	if err != nil {
		return err
	}
	if fenced || uuid == "" || uuid != expected {
		return fmt.Errorf("expected writable server changed")
	}
	return nil
}

func immediateBinlogSuccessor(before, after string) bool {
	i, j := strings.LastIndexByte(before, '.'), strings.LastIndexByte(after, '.')
	if i < 1 || j < 1 || before[:i] != after[:j] {
		return false
	}
	x, err := strconv.ParseUint(before[i+1:], 10, 63)
	y, nextErr := strconv.ParseUint(after[j+1:], 10, 63)
	return err == nil && nextErr == nil && x > 0 && y == x+1
}
