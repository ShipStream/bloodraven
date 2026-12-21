package backupmeta

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Schema inventory sentinel (issue #373).
//
// The backup Job reads the schema list mysqlsh wrote into this attempt's
// @.json (the schemas the dump contains, fixed when the dump took its
// snapshot) and prints it on the log line after the
// BLOODRAVEN_DUMP_COMPLETE sentinel:
//
//	BLOODRAVEN_DUMP_SCHEMAS v=2 location=<loc> state=Complete count=<n> consistent=true gtidExecutedInconsistent=false schemas=<escaped JSON array>
//	BLOODRAVEN_DUMP_SCHEMAS v=2 location=<loc> state=Unknown reason=<escaped text>
//
// The operator copies it into MysqlBackup.status.dump. It is a separate line
// so that a large inventory can never cost the completion sentinel, whose
// location certifies the backup, and it carries the same location so that a
// line is only ever matched to its own completion.
const dumpSchemasPrefix = "BLOODRAVEN_DUMP_SCHEMAS"

// Bounds of the inventory the sentinel and status carry. A dump with more
// schemas, or with names whose encoded list exceeds the byte bound, is
// reported Truncated: the sorted names that fit, and the total count.
const (
	// MaxInventorySchemas is the most schema names an inventory lists.
	MaxInventorySchemas = 1000
	// MaxInventoryEncodedBytes bounds the encoded schemas token, so the
	// line stays far below the operator's log read limits.
	MaxInventoryEncodedBytes = 32 * 1024
	// MaxSchemaNameChars is MySQL's identifier length limit (NAME_CHAR_LEN).
	MaxSchemaNameChars = 64
	// MaxInventoryReasonChars bounds an Unknown inventory's reason.
	MaxInventoryReasonChars = 512
)

// InventoryState says how much of a dump's schema list an inventory holds.
type InventoryState string

const (
	// InventoryComplete lists every schema the dump contains.
	InventoryComplete InventoryState = "Complete"
	// InventoryTruncated lists the first names (sorted by byte order) of a
	// dump whose list exceeds the bounds; Count is the full number. A name
	// not listed may or may not be in the dump.
	InventoryTruncated InventoryState = "Truncated"
	// InventoryUnknown lists nothing: the dump's metadata could not be read.
	InventoryUnknown InventoryState = "Unknown"
)

// DumpSchemas is one BLOODRAVEN_DUMP_SCHEMAS line.
type DumpSchemas struct {
	Location string
	State    InventoryState
	// Schemas is sorted by byte order and duplicate-free.
	Schemas []string
	// Count is the number of schemas the dump's metadata lists; 0 for
	// Unknown. At most math.MaxInt32, the range of status.dump.schemaCount.
	Count int
	// Consistent is @.json's consistent: the consistency mode mysqlsh ran
	// the dump with (its consistent option). It is the mode mysqlsh
	// reported, not a check of the result. nil when the metadata did not
	// say.
	Consistent *bool
	// GtidExecutedInconsistent is @.json's gtidExecutedInconsistent:
	// mysqlsh's own observation that the gtidExecuted it recorded may not
	// match the dumped data. A dump can report consistent true and still
	// set it; PITR refuses such a dump. nil when the metadata did not say.
	GtidExecutedInconsistent *bool
	// Reason explains an Unknown inventory.
	Reason string
}

// NewDumpSchemas builds the inventory of a dump whose metadata listed all.
// It sorts and de-duplicates the names and keeps the longest sorted prefix
// within the bounds; a name that is not a valid schema name makes the
// inventory Unknown rather than listing something MySQL could not hold.
func NewDumpSchemas(location string, all []string, consistent *bool) DumpSchemas {
	if len(all) > math.MaxInt32 {
		return UnknownDumpSchemas(location, fmt.Sprintf("the dump metadata lists %d schemas, more than this release reports", len(all)))
	}
	names := slices.Clone(all)
	slices.Sort(names)
	names = slices.Compact(names)
	for _, n := range names {
		if err := checkSchemaName(n); err != nil {
			return UnknownDumpSchemas(location, fmt.Sprintf("the dump metadata lists an invalid schema name: %v", err))
		}
	}
	out := DumpSchemas{Location: location, State: InventoryComplete, Count: len(names), Consistent: consistent}
	kept := names
	if len(kept) > MaxInventorySchemas {
		kept = kept[:MaxInventorySchemas]
	}
	if len(encodeSchemaList(kept)) > MaxInventoryEncodedBytes {
		// The longest prefix whose encoding fits: the encoded length
		// grows with the prefix, so a binary search finds it.
		lo, hi := 0, len(kept)-1 // the prefix of lo names fits; of hi+1 does not
		for lo < hi {
			mid := (lo + hi + 1) / 2
			if len(encodeSchemaList(kept[:mid])) <= MaxInventoryEncodedBytes {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		kept = kept[:lo]
	}
	if len(kept) < len(names) {
		out.State = InventoryTruncated
	}
	out.Schemas = kept
	return out
}

// UnknownDumpSchemas is the inventory of a dump whose metadata could not be
// read.
func UnknownDumpSchemas(location, reason string) DumpSchemas {
	return DumpSchemas{Location: location, State: InventoryUnknown, Reason: truncateRunes(strings.ToValidUTF8(reason, "\uFFFD"), MaxInventoryReasonChars)}
}

// canonicalSchemaList is the one JSON encoding of names the sentinel
// carries, before percent encoding.
func canonicalSchemaList(names []string) string {
	if names == nil {
		names = []string{}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(names)
	return strings.TrimSuffix(buf.String(), "\n")
}

func encodeSchemaList(names []string) string {
	return EscapeValue(canonicalSchemaList(names))
}

// FormatDumpSchemas produces the version-2 inventory line.
func FormatDumpSchemas(d DumpSchemas) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s v=2 location=%s state=%s", dumpSchemasPrefix, EscapeValue(d.Location), EscapeValue(string(d.State)))
	if d.State == InventoryUnknown {
		fmt.Fprintf(&b, " reason=%s", EscapeValue(d.Reason))
		return b.String()
	}
	fmt.Fprintf(&b, " count=%d", d.Count)
	if d.Consistent != nil {
		fmt.Fprintf(&b, " consistent=%t", *d.Consistent)
	}
	if d.GtidExecutedInconsistent != nil {
		fmt.Fprintf(&b, " gtidExecutedInconsistent=%t", *d.GtidExecutedInconsistent)
	}
	fmt.Fprintf(&b, " schemas=%s", encodeSchemaList(d.Schemas))
	return b.String()
}

// IsDumpSchemasLine reports whether line is an inventory line by its
// prefix, whether or not ParseDumpSchemas accepts it.
func IsDumpSchemasLine(line string) bool {
	fields := strings.Fields(line)
	return len(fields) > 0 && fields[0] == dumpSchemasPrefix
}

// ParseDumpSchemas decodes one inventory line. It refuses anything this
// release would not write: an unversioned line, an unknown state, a count
// that is inconsistent or outside int32, a list that is not the canonical
// encoding (so no malformed UTF-8, which a JSON decoder would silently
// replace with another name), unsorted or duplicate names, invalid names, or
// a list over the bounds. A refused line is treated as no inventory.
func ParseDumpSchemas(line string) (DumpSchemas, bool) {
	tokens, ok := ParseTokens(line, dumpSchemasPrefix)
	if !ok || tokens["v"] != "2" {
		return DumpSchemas{}, false
	}
	d := DumpSchemas{Location: tokens["location"], State: InventoryState(tokens["state"])}
	if !utf8.ValidString(d.Location) {
		return DumpSchemas{}, false
	}
	switch d.State {
	case InventoryUnknown:
		d.Reason = truncateRunes(strings.ToValidUTF8(tokens["reason"], "\uFFFD"), MaxInventoryReasonChars)
		return d, true
	case InventoryComplete, InventoryTruncated:
	default:
		return DumpSchemas{}, false
	}
	count, err := strconv.ParseInt(tokens["count"], 10, 32)
	if err != nil || count < 0 {
		return DumpSchemas{}, false
	}
	d.Count = int(count)
	for token, dst := range map[string]**bool{"consistent": &d.Consistent, "gtidExecutedInconsistent": &d.GtidExecutedInconsistent} {
		switch tokens[token] {
		case "":
		case "true", "false":
			v := tokens[token] == "true"
			*dst = &v
		default:
			return DumpSchemas{}, false
		}
	}
	raw, present := tokens["schemas"]
	if !present || !utf8.ValidString(raw) {
		return DumpSchemas{}, false
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	if err := dec.Decode(&d.Schemas); err != nil || dec.More() || d.Schemas == nil && raw != "[]" {
		return DumpSchemas{}, false
	}
	if d.Schemas == nil {
		d.Schemas = []string{}
	}
	// Only the canonical encoding within the advertised bound: what the
	// decoder accepted is then exactly what the line said.
	if raw != canonicalSchemaList(d.Schemas) || len(EscapeValue(raw)) > MaxInventoryEncodedBytes {
		return DumpSchemas{}, false
	}
	if len(d.Schemas) > MaxInventorySchemas || !slices.IsSorted(d.Schemas) || len(slices.Compact(slices.Clone(d.Schemas))) != len(d.Schemas) {
		return DumpSchemas{}, false
	}
	for _, n := range d.Schemas {
		if checkSchemaName(n) != nil {
			return DumpSchemas{}, false
		}
	}
	switch {
	case d.State == InventoryComplete && len(d.Schemas) != d.Count:
		return DumpSchemas{}, false
	case d.State == InventoryTruncated && len(d.Schemas) >= d.Count:
		return DumpSchemas{}, false
	}
	return d, true
}

// MysqlshDumpInventory is the part of mysqlsh's @.json the inventory reads.
type MysqlshDumpInventory struct {
	// Schemas is nil when @.json has no schemas key: a dump format this
	// release does not know, whose inventory is unknown.
	Schemas []string
	// Consistent is the consistency mode mysqlsh reports it dumped with.
	Consistent *bool
	// GtidExecutedInconsistent is mysqlsh's separate observation about
	// the recorded gtidExecuted.
	GtidExecutedInconsistent *bool
	// Begin is @.json's begin, the dumping process's wall clock when the
	// dump started, as written ("YYYY-MM-DD HH:MM:SS"); "" when absent.
	Begin string
}

// ErrNoSchemaList reports an @.json without a schemas list.
var ErrNoSchemaList = errors.New("@.json has no schemas list")

// ParseMysqlshDumpInventory reads the schema list and consistency of a
// dump from its @.json. An empty list is a valid dump of no schemas; an
// absent or null one is not an inventory.
func ParseMysqlshDumpInventory(raw []byte) (MysqlshDumpInventory, error) {
	var probe struct {
		Schemas                  json.RawMessage `json:"schemas"`
		Consistent               json.RawMessage `json:"consistent"`
		GtidExecutedInconsistent json.RawMessage `json:"gtidExecutedInconsistent"`
		Begin                    *string         `json:"begin"`
	}
	// encoding/json replaces malformed UTF-8 with U+FFFD, which would
	// publish a schema name the dump does not hold.
	if !utf8.Valid(raw) {
		return MysqlshDumpInventory{}, errors.New("decode @.json: it is not valid UTF-8")
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return MysqlshDumpInventory{}, fmt.Errorf("decode @.json: %w", err)
	}
	if len(probe.Schemas) == 0 || string(probe.Schemas) == "null" {
		return MysqlshDumpInventory{}, ErrNoSchemaList
	}
	var inv MysqlshDumpInventory
	if err := json.Unmarshal(probe.Schemas, &inv.Schemas); err != nil {
		return MysqlshDumpInventory{}, fmt.Errorf("decode @.json schemas: %w", err)
	}
	if inv.Schemas == nil {
		inv.Schemas = []string{}
	}
	for name, f := range map[string]struct {
		raw json.RawMessage
		dst **bool
	}{"consistent": {probe.Consistent, &inv.Consistent}, "gtidExecutedInconsistent": {probe.GtidExecutedInconsistent, &inv.GtidExecutedInconsistent}} {
		if len(f.raw) == 0 || string(f.raw) == "null" {
			continue
		}
		var v bool
		if err := json.Unmarshal(f.raw, &v); err != nil {
			return MysqlshDumpInventory{}, fmt.Errorf("decode @.json %s: %w", name, err)
		}
		*f.dst = &v
	}
	if probe.Begin != nil {
		inv.Begin = *probe.Begin
	}
	return inv, nil
}

func checkSchemaName(n string) error {
	switch {
	case n == "":
		return errors.New("empty name")
	case !utf8.ValidString(n):
		return fmt.Errorf("%q is not UTF-8", n)
	case utf8.RuneCountInString(n) > MaxSchemaNameChars:
		return fmt.Errorf("%q is longer than %d characters", n, MaxSchemaNameChars)
	}
	return nil
}

func truncateRunes(s string, limit int) string {
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	r := []rune(s)
	return string(r[:limit])
}
