package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Schema inventory collection (issue #373).
//
// The inventory is optional data about a backup, so collecting it obeys
// three rules:
//
//   - It never fails or delays a backup. It adds no remote call to what the
//     Job must do before its deadline: an encrypted Job reads the staged
//     files it has just uploaded, and a plaintext Job reads the artifact
//     while the required stamp end step runs, and is not waited for.
//   - It only reports metadata that provably belongs to this attempt (see
//     inventoryFromDumpMetadata, stagedDumpInventory and
//     pendingDumpInventory). Anything else is an Unknown inventory.
//   - Every problem is an Unknown inventory with the reason.
const (
	mysqlshDumpJSONName = "@.json"
	mysqlshDoneJSONName = "@.done.json"
)

// attemptWindow is the wall-clock span of the dumping process of this
// attempt, on the clock that process wrote @.json's begin and
// @.done.json's end with (the pod's, in UTC).
type attemptWindow struct {
	// began is read just before mysqlsh started the dump.
	began time.Time
	// now is read once the dump's metadata had been read.
	now time.Time
}

// parseMysqlshWallClock parses the "YYYY-MM-DD HH:MM:SS" (UTC, whole
// seconds, truncated) mysqlsh writes as @.json's begin and @.done.json's
// end, also accepting a fraction.
func parseMysqlshWallClock(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{"2006-01-02 15:04:05.999999", time.RFC3339Nano, "2006-01-02T15:04:05.999999"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("%q is not a timestamp", s)
}

// inventoryFromDumpMetadata builds the inventory from the bytes of one
// dump's @.json and @.done.json. The done marker must parse and carry a
// valid end: a dump without one did not finish, and a marker that is
// present but damaged proves nothing. When @.json carries a begin, the end
// must not precede it, so the two files are from one dump. With a window
// (a plaintext Job, whose files are read back from the shared dump
// location) both times must lie inside this attempt's span, which an
// earlier attempt's leftover files cannot: @.json must then carry a begin.
func inventoryFromDumpMetadata(location string, dumpJSON, doneJSON []byte, window *attemptWindow) backupmeta.DumpSchemas {
	unknown := func(format string, args ...any) backupmeta.DumpSchemas {
		return backupmeta.UnknownDumpSchemas(location, fmt.Sprintf(format, args...))
	}
	var done mysqlshDoneJSON
	if err := json.Unmarshal(doneJSON, &done); err != nil {
		return unknown("the dump's @.done.json is unreadable (%v); it does not show that the dump finished", err)
	}
	end, err := parseMysqlshWallClock(done.End)
	if err != nil {
		return unknown("the dump's @.done.json has no valid end (%v); it does not show that the dump finished", err)
	}
	inv, err := backupmeta.ParseMysqlshDumpInventory(dumpJSON)
	if err != nil {
		if errors.Is(err, backupmeta.ErrNoSchemaList) {
			return unknown("the dump's @.json lists no schemas key; the dump format is not one this release reads")
		}
		return unknown("%v", err)
	}
	var begin time.Time
	if inv.Begin != "" {
		if begin, err = parseMysqlshWallClock(inv.Begin); err != nil {
			return unknown("the dump's @.json begin: %v", err)
		}
		// Both are truncated to whole seconds by mysqlsh.
		if end.Before(begin.Truncate(time.Second)) {
			return unknown("the dump's @.done.json end %s precedes its @.json begin %s; the two files are not from one dump", done.End, inv.Begin)
		}
	}
	if window != nil {
		if inv.Begin == "" {
			return unknown("the dump's @.json has no begin; it cannot be tied to this attempt")
		}
		if earliest := window.began.Truncate(time.Second); begin.Before(earliest) {
			return unknown("the dump's @.json begin %s is before this attempt started its dump (%s); it is an earlier attempt's file", inv.Begin, earliest.Format(time.RFC3339))
		}
		if begin.After(window.now) || end.After(window.now) {
			return unknown("the dump's metadata (begin %s, end %s) is later than this attempt's clock (%s); it cannot be tied to this attempt", inv.Begin, done.End, window.now.UTC().Format(time.RFC3339))
		}
	}
	out := backupmeta.NewDumpSchemas(location, inv.Schemas, inv.Consistent)
	if out.State != backupmeta.InventoryUnknown {
		out.GtidExecutedInconsistent = inv.GtidExecutedInconsistent
	}
	return out
}

// stagedDumpInventory is the inventory of an encrypted Job, read from the
// staging directory after the upload: no store is involved, so nothing here
// can hold the Job open. digests is what this run of encryptAndUpload
// uploaded (plaintext sha256 by relative path). Both metadata files must be
// in it, and the bytes parsed must hash to the digest uploaded, so the
// inventory describes exactly the objects this attempt wrote and never a
// same-key object an earlier attempt left at the location.
func stagedDumpInventory(srcDir string, digests map[string]string, location string) (inv backupmeta.DumpSchemas) {
	defer func() {
		if r := recover(); r != nil {
			inv = backupmeta.UnknownDumpSchemas(location, fmt.Sprintf("read the staged dump's metadata: panic: %v", r))
		}
	}()
	read := func(name string) ([]byte, string) {
		want, uploaded := digests[name]
		if !uploaded {
			return nil, fmt.Sprintf("this upload held no %s; the staged dump did not finish", name)
		}
		data, err := readBoundedRegularFile(filepath.Join(srcDir, name), maxDumpMetaObjectBytes)
		if err != nil {
			return nil, fmt.Sprintf("read staged %s: %v", name, err)
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != want {
			return nil, fmt.Sprintf("staged %s changed after it was uploaded", name)
		}
		return data, ""
	}
	doneJSON, reason := read(mysqlshDoneJSONName)
	if reason != "" {
		return backupmeta.UnknownDumpSchemas(location, reason)
	}
	dumpJSON, reason := read(mysqlshDumpJSONName)
	if reason != "" {
		return backupmeta.UnknownDumpSchemas(location, reason)
	}
	return inventoryFromDumpMetadata(location, dumpJSON, doneJSON, nil)
}

// readBoundedRegularFile reads a regular file of at most limit bytes.
func readBoundedRegularFile(name string, limit int64) ([]byte, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file (mode %s)", info.Mode())
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w of %d bytes", errDumpObjectTooLarge, limit)
	}
	return data, nil
}

// readDumpInventory reads the dump's two metadata objects under dumpKey
// from store, side by side, and builds the inventory. began is when this
// attempt started its dump.
func readDumpInventory(ctx context.Context, store sidecar.ArchiveStore, dumpKey, location string, began time.Time) backupmeta.DumpSchemas {
	dumpKey = strings.Trim(dumpKey, "/")
	if dumpKey == "" || dumpKey == "." {
		return backupmeta.UnknownDumpSchemas(location, "the dump location has no key")
	}
	type object struct {
		data   []byte
		reason string
	}
	read := func(name, missing string) <-chan object {
		ch := make(chan object, 1)
		go func() {
			defer func() {
				if r := recover(); r != nil {
					ch <- object{reason: fmt.Sprintf("read %s: panic: %v", name, r)}
				}
			}()
			key := path.Join(dumpKey, name)
			data, ok, err := readDumpObject(ctx, store, key, maxDumpMetaObjectBytes)
			switch {
			case err != nil:
				ch <- object{reason: fmt.Sprintf("read %s: %v", key, err)}
			case !ok:
				ch <- object{reason: missing}
			default:
				ch <- object{data: data}
			}
		}()
		return ch
	}
	doneCh := read(mysqlshDoneJSONName, "the dump has no @.done.json; it did not finish")
	dumpCh := read(mysqlshDumpJSONName, "the dump has no @.json")
	done, dump := <-doneCh, <-dumpCh
	if done.reason != "" {
		return backupmeta.UnknownDumpSchemas(location, done.reason)
	}
	if dump.reason != "" {
		return backupmeta.UnknownDumpSchemas(location, dump.reason)
	}
	return inventoryFromDumpMetadata(location, dump.data, done.data, &attemptWindow{began: began, now: time.Now()})
}

// localInventoryWait bounds the wait for the metadata of a dump on a
// mounted volume, which is read before the stamp end step. The two files
// were written by the dump that has just returned, on the volume the end
// step writes next.
var localInventoryWait = 5 * time.Second

// pendingDumpInventory is a plaintext Job's inventory read, running beside
// the stamp end step (backup-stamp --end --inventory). The end step is the
// Job's last required storage access; the inventory read gets the time
// that step takes and no more, so it cannot move the moment the Job
// finishes, however the store behaves. The result is reported only after
// the end step succeeded: the location then held this backup's own stamp,
// unfinished until this attempt finished it, and the metadata's begin and
// end lie inside this attempt's dump (attemptWindow).
type pendingDumpInventory struct {
	location string
	result   chan backupmeta.DumpSchemas
	cancel   context.CancelFunc
}

func startDumpInventory(ctx context.Context, store sidecar.ArchiveStore, dumpKey, location string, began time.Time) *pendingDumpInventory {
	ictx, cancel := context.WithCancel(ctx)
	p := &pendingDumpInventory{location: location, result: make(chan backupmeta.DumpSchemas, 1), cancel: cancel}
	go func() {
		defer func() {
			if r := recover(); r != nil {
				p.result <- backupmeta.UnknownDumpSchemas(location, fmt.Sprintf("read the dump's metadata: panic: %v", r))
			}
		}()
		p.result <- readDumpInventory(ictx, store, dumpKey, location, began)
	}()
	return p
}

// settle waits at most d for the read. It is used before the end step, for
// a dump on a mounted volume; a remote store is never waited for.
func (p *pendingDumpInventory) settle(d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case inv := <-p.result:
		p.result <- inv
	case <-t.C:
	}
}

// harvest returns the inventory if the read has finished, and abandons it
// otherwise. It never blocks.
func (p *pendingDumpInventory) harvest() backupmeta.DumpSchemas {
	defer p.cancel()
	select {
	case inv := <-p.result:
		return inv
	default:
		return backupmeta.UnknownDumpSchemas(p.location, "the read of the dump's metadata had not finished when the backup stamp was finished; a finished backup does not wait for it")
	}
}
