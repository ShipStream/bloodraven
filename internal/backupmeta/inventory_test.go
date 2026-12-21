package backupmeta

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func boolp(v bool) *bool { return &v }

func TestDumpSchemasRoundTrip(t *testing.T) {
	for _, tc := range []DumpSchemas{
		NewDumpSchemas("prod/ns_ns/nightly-1", []string{"tenant_b", "tenant_a", "tenant_a"}, boolp(true)),
		NewDumpSchemas("s3://b/p/x/", []string{"we ird", "a,b", `q"uote`, "back\\slash", "pct%20", "plus+", "備份", "tab\there", "eq=sign", "[]"}, boolp(false)),
		NewDumpSchemas("/backups/db dumps/x", []string{}, nil),
		UnknownDumpSchemas("loc", "read orders/@.json: 503 Slow Down\nretry"),
	} {
		t.Run(tc.Location, func(t *testing.T) {
			line := FormatDumpSchemas(tc)
			if strings.ContainsAny(line, "\n\r") {
				t.Fatalf("multi-line sentinel %q", line)
			}
			got, ok := ParseDumpSchemas(line)
			if !ok {
				t.Fatalf("refused own line %q", line)
			}
			if got.Location != tc.Location || got.State != tc.State || got.Count != tc.Count || got.Reason != tc.Reason ||
				!slices.Equal(got.Schemas, tc.Schemas) || (got.Consistent == nil) != (tc.Consistent == nil) ||
				got.Consistent != nil && *got.Consistent != *tc.Consistent {
				t.Fatalf("round trip\n got %+v\nwant %+v", got, tc)
			}
		})
	}
}

func TestNewDumpSchemasBounds(t *testing.T) {
	names := func(n, width int) []string {
		var out []string
		for i := range n {
			out = append(out, fmt.Sprintf("s%0*d", width-1, i))
		}
		return out
	}
	t.Run("count", func(t *testing.T) {
		d := NewDumpSchemas("l", names(MaxInventorySchemas+5, 6), nil)
		if d.State != InventoryTruncated || d.Count != MaxInventorySchemas+5 || len(d.Schemas) != MaxInventorySchemas || d.Schemas[0] != "s00000" {
			t.Fatalf("state %s count %d listed %d first %q", d.State, d.Count, len(d.Schemas), d.Schemas[0])
		}
	})
	t.Run("exactly the count bound is complete", func(t *testing.T) {
		d := NewDumpSchemas("l", names(MaxInventorySchemas, 6), nil)
		if d.State != InventoryComplete || len(d.Schemas) != MaxInventorySchemas {
			t.Fatalf("state %s listed %d", d.State, len(d.Schemas))
		}
	})
	t.Run("bytes", func(t *testing.T) {
		// 1000 64-character non-ASCII names encode to far over the bound.
		var wide []string
		for i := range MaxInventorySchemas {
			wide = append(wide, fmt.Sprintf("%04d", i)+strings.Repeat("é", 60))
		}
		d := NewDumpSchemas("l", wide, nil)
		token := encodeSchemaList(d.Schemas)
		if d.State != InventoryTruncated || d.Count != MaxInventorySchemas || len(token) > MaxInventoryEncodedBytes || len(d.Schemas) == 0 {
			t.Fatalf("state %s count %d listed %d token %d bytes", d.State, d.Count, len(d.Schemas), len(token))
		}
		// The prefix is as long as fits: one more name would not.
		if next := encodeSchemaList(wide[:len(d.Schemas)+1]); len(next) <= MaxInventoryEncodedBytes {
			t.Fatalf("stopped early at %d names (%d bytes with one more)", len(d.Schemas), len(next))
		}
		if _, ok := ParseDumpSchemas(FormatDumpSchemas(d)); !ok {
			t.Fatal("refused a truncated line")
		}
	})
	t.Run("invalid names make the inventory unknown", func(t *testing.T) {
		for _, bad := range []string{"", strings.Repeat("x", MaxSchemaNameChars+1), "bad\xffutf8"} {
			if d := NewDumpSchemas("l", []string{"ok", bad}, boolp(true)); d.State != InventoryUnknown || len(d.Schemas) != 0 || d.Reason == "" {
				t.Fatalf("%q: %+v", bad, d)
			}
		}
		if d := NewDumpSchemas("l", []string{strings.Repeat("備", MaxSchemaNameChars)}, nil); d.State != InventoryComplete {
			t.Fatalf("64 multibyte characters are a valid name: %+v", d)
		}
	})
}

func TestParseDumpSchemasRefusals(t *testing.T) {
	good := FormatDumpSchemas(NewDumpSchemas("l", []string{"a", "b"}, boolp(true)))
	if _, ok := ParseDumpSchemas(good); !ok {
		t.Fatalf("refused %q", good)
	}
	for _, line := range []string{
		"BLOODRAVEN_DUMP_SCHEMAS location=l state=Complete count=0 schemas=%5B%5D", // unversioned
		"BLOODRAVEN_DUMP_SCHEMAS v=3 location=l state=Complete count=0 schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Partial count=0 schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=1 schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=x schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0 schemas=null",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0 schemas=%5B%5D%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0 consistent=maybe schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=2 schemas=" + EscapeValue(`["b","a"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=2 schemas=" + EscapeValue(`["a","a"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=1 schemas=" + EscapeValue(`[""]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Truncated count=2 schemas=" + EscapeValue(`["a","b"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0 schemas=bad%",
		// Review: a count outside int32 would be cast negative into
		// status.dump.schemaCount and cost the whole status patch.
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Truncated count=2147483648 schemas=" + EscapeValue(`["a"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Truncated count=9223372036854775807 schemas=" + EscapeValue(`["a"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Truncated count=-1 schemas=" + EscapeValue(`["a"]`),
		// Only the canonical encoding: no spacing, no escapes this
		// release does not write.
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=2 schemas=" + EscapeValue(`["a", "b"]`),
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=1 schemas=" + EscapeValue(`["\u0061"]`),
		// Malformed UTF-8, which a JSON decoder would replace with
		// U+FFFD and so publish another schema name.
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=1 schemas=%5B%22ten%FFant%22%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l%FF state=Complete count=0 schemas=%5B%5D",
		"BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=0 gtidExecutedInconsistent=perhaps schemas=%5B%5D",
		"BLOODRAVEN_DUMP_COMPLETE v=2 location=l",
	} {
		if d, ok := ParseDumpSchemas(line); ok {
			t.Errorf("accepted %q as %+v", line, d)
		}
	}
}

// The parser enforces the advertised bounds itself: a list within the
// name-count bound whose encoding is over MaxInventoryEncodedBytes is
// refused, and the largest count status can hold is accepted.
func TestParseDumpSchemasBounds(t *testing.T) {
	var wide []string
	for i := range MaxInventorySchemas {
		wide = append(wide, fmt.Sprintf("%s%04d", strings.Repeat("備", MaxSchemaNameChars-4), i))
	}
	over := "BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Complete count=" + fmt.Sprint(len(wide)) + " schemas=" + encodeSchemaList(wide)
	if len(encodeSchemaList(wide)) <= MaxInventoryEncodedBytes {
		t.Fatal("test premise broken: the list fits the byte bound")
	}
	if d, ok := ParseDumpSchemas(over); ok {
		t.Fatalf("accepted a list of %d encoded bytes: state %s", len(encodeSchemaList(wide)), d.State)
	}
	max := "BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Truncated count=2147483647 schemas=" + EscapeValue(`["a"]`)
	if d, ok := ParseDumpSchemas(max); !ok || d.Count != math.MaxInt32 {
		t.Fatalf("refused the largest count: %+v %v", d, ok)
	}
	// What this release writes for the same names is within the bound and
	// accepted.
	d := NewDumpSchemas("l", wide, nil)
	if got, ok := ParseDumpSchemas(FormatDumpSchemas(d)); !ok || got.State != InventoryTruncated || got.Count != len(wide) {
		t.Fatalf("own truncated line refused: %+v %v", got, ok)
	}
	// An Unknown reason with malformed UTF-8 is still an Unknown
	// inventory, with the bytes replaced.
	if got, ok := ParseDumpSchemas("BLOODRAVEN_DUMP_SCHEMAS v=2 location=l state=Unknown reason=bo%FFom"); !ok || got.State != InventoryUnknown || !utf8.ValidString(got.Reason) {
		t.Fatalf("unknown with malformed reason: %+v %v", got, ok)
	}
}

// consistent and gtidExecutedInconsistent are separate observations and
// both travel in the line.
func TestDumpSchemasGtidObservationRoundTrip(t *testing.T) {
	d := NewDumpSchemas("l", []string{"a"}, boolp(true))
	d.GtidExecutedInconsistent = boolp(true)
	got, ok := ParseDumpSchemas(FormatDumpSchemas(d))
	if !ok || got.Consistent == nil || !*got.Consistent || got.GtidExecutedInconsistent == nil || !*got.GtidExecutedInconsistent {
		t.Fatalf("round trip %+v %v", got, ok)
	}
	d.GtidExecutedInconsistent = nil
	if got, ok = ParseDumpSchemas(FormatDumpSchemas(d)); !ok || got.GtidExecutedInconsistent != nil {
		t.Fatalf("absent observation invented: %+v %v", got, ok)
	}
}

// The schema list and consistency come from a real @.json: mysqlsh 26.10
// dumpInstance of mysql 9.7.4 with excludeSchemas ["skipme"] and an empty
// schema named "we ird" (sysvars and host names trimmed).
func TestParseMysqlshDumpInventoryFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/mysqlsh-26.10-dump.json")
	if err != nil {
		t.Fatal(err)
	}
	inv, err := ParseMysqlshDumpInventory(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(inv.Schemas, []string{"we ird", "a1"}) || inv.Consistent == nil || !*inv.Consistent {
		t.Fatalf("inventory %+v", inv)
	}
	// The same file carries mysqlsh's separate GTID observation and the
	// dump's begin, which ties the file to the attempt that wrote it.
	if inv.GtidExecutedInconsistent == nil || *inv.GtidExecutedInconsistent || inv.Begin != "2026-12-13 01:22:30" {
		t.Fatalf("gtidExecutedInconsistent %v begin %q", inv.GtidExecutedInconsistent, inv.Begin)
	}
	d := NewDumpSchemas("l", inv.Schemas, inv.Consistent)
	if d.State != InventoryComplete || !slices.Equal(d.Schemas, []string{"a1", "we ird"}) || d.Count != 2 {
		t.Fatalf("dump schemas %+v", d)
	}
}

func TestParseMysqlshDumpInventory(t *testing.T) {
	for _, tc := range []struct {
		raw        string
		want       []string
		consistent *bool
		err        string
	}{
		{raw: `{"schemas":[],"consistent":false}`, want: []string{}, consistent: boolp(false)},
		{raw: `{"schemas":["x"]}`, want: []string{"x"}},
		{raw: `{"schemas":["x"],"consistent":null}`, want: []string{"x"}},
		{raw: `{"consistent":true}`, err: "no schemas list"},
		{raw: `{"schemas":null}`, err: "no schemas list"},
		{raw: `{"schemas":"x"}`, err: "decode @.json schemas"},
		{raw: `{"schemas":[],"consistent":"yes"}`, err: "decode @.json consistent"},
		{raw: `not json`, err: "decode @.json"},
		{raw: "{\"schemas\":[\"ten\xffant\"]}", err: "not valid UTF-8"},
		{raw: `{"schemas":[],"gtidExecutedInconsistent":"no"}`, err: "decode @.json gtidExecutedInconsistent"},
	} {
		inv, err := ParseMysqlshDumpInventory([]byte(tc.raw))
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: err %v, want %q", tc.raw, err, tc.err)
			}
			continue
		}
		if err != nil || !slices.Equal(inv.Schemas, tc.want) || (inv.Consistent == nil) != (tc.consistent == nil) ||
			inv.Consistent != nil && *inv.Consistent != *tc.consistent {
			t.Errorf("%s: %+v, %v", tc.raw, inv, err)
		}
	}
}
