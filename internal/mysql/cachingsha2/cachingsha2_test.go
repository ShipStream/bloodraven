package cachingsha2_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// vectorFile is testdata/vectors.json as
// TestTenantVerifyNativeCachingSHA2Vectors (internal/controller) writes it.
type vectorFile struct {
	Image        string   `json:"image"`
	MySQLVersion string   `json:"mysqlVersion"`
	Vectors      []vector `json:"vectors"`
	OtherPlugins []struct {
		Plugin     string `json:"plugin"`
		AuthString []byte `json:"authString"`
	} `json:"otherPlugins"`
}

type vector struct {
	Name           string   `json:"name"`
	Renderer       string   `json:"renderer"`
	Host           string   `json:"host"`
	Rounds         int      `json:"rounds"`
	Password       string   `json:"password"`
	AuthString     []byte   `json:"authString"`
	WrongPasswords []string `json:"wrongPasswords"`
}

func loadVectors(t testing.TB) vectorFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var f vectorFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Vectors) == 0 {
		t.Fatal("testdata/vectors.json holds no vectors")
	}
	return f
}

// TestCachingSHA2GoldenVectors checks hashes a real MySQL server stored for
// accounts the operator's renderers created: Verify accepts the password,
// and Hash with the stored salt and rounds reproduces the stored bytes.
func TestCachingSHA2GoldenVectors(t *testing.T) {
	t.Parallel()
	f := loadVectors(t)
	// The fixture must cover what the plan requires; a regenerated file
	// that lost a case fails here rather than silently testing less.
	rounds := map[int]bool{}
	names := map[string]bool{}
	renderers := map[string]bool{}
	for _, v := range f.Vectors {
		rounds[v.Rounds] = true
		names[v.Name] = true
		renderers[v.Renderer] = true
	}
	for _, r := range []int{5000, 10000} {
		if !rounds[r] {
			t.Errorf("no vector at %d rounds", r)
		}
	}
	for _, n := range []string{"one byte", "256 bytes", "single quotes", "double quotes", "backslashes", "non-ASCII"} {
		if !names[n] {
			t.Errorf("no %q vector", n)
		}
	}
	for _, r := range []string{"owner", "users"} {
		if !renderers[r] {
			t.Errorf("no vector from the %s renderer", r)
		}
	}
	for _, v := range f.Vectors {
		got, err := cachingsha2.Rounds(v.AuthString)
		if err != nil || got != v.Rounds {
			t.Errorf("%s/%d@%s: Rounds = %d, %v", v.Name, v.Rounds, v.Host, got, err)
			continue
		}
		ok, err := cachingsha2.Verify(v.AuthString, v.Password)
		if err != nil || !ok {
			t.Errorf("%s/%d@%s: Verify(password) = %v, %v, want true", v.Name, v.Rounds, v.Host, ok, err)
		}
		salt := v.AuthString[7 : 7+cachingsha2.SaltLength]
		if h := cachingsha2.Hash(v.Password, salt, v.Rounds); !bytes.Equal(h, v.AuthString) {
			t.Errorf("%s/%d@%s: Hash does not reproduce the stored string", v.Name, v.Rounds, v.Host)
		}
	}
	for _, o := range f.OtherPlugins {
		if ok, err := cachingsha2.Verify(o.AuthString, "Plain-Password-1"); ok || !errors.Is(err, cachingsha2.ErrUnsupportedFormat) {
			t.Errorf("%s string: Verify = %v, %v, want ErrUnsupportedFormat", o.Plugin, ok, err)
		}
	}
}

// TestCachingSHA2NegativeVectors: the same real hashes never verify a wrong
// password (the near misses a real login refused, a trailing NUL) or a
// damaged string (one byte flipped, truncated, extended).
func TestCachingSHA2NegativeVectors(t *testing.T) {
	t.Parallel()
	f := loadVectors(t)
	notTrue := func(t *testing.T, what string, auth []byte, password string) {
		t.Helper()
		ok, err := cachingsha2.Verify(auth, password)
		if ok {
			t.Errorf("%s: Verify = true", what)
		}
		if err != nil && err != cachingsha2.ErrUnsupportedFormat {
			t.Errorf("%s: error %v is not the bare sentinel", what, err)
		}
	}
	sweptRounds := map[int]bool{}
	for _, v := range f.Vectors {
		label := v.Name + "@" + v.Host
		if len(v.WrongPasswords) == 0 {
			t.Errorf("%s: no wrong passwords recorded", label)
		}
		for _, w := range v.WrongPasswords {
			if w == v.Password {
				t.Fatalf("%s: a recorded wrong password is the password", label)
			}
			notTrue(t, label+": recorded wrong password", v.AuthString, w)
		}
		notTrue(t, label+": trailing NUL", v.AuthString, v.Password+"\x00")
		notTrue(t, label+": truncated", v.AuthString[:len(v.AuthString)-1], v.Password)
		notTrue(t, label+": extended", append(bytes.Clone(v.AuthString), 'A'), v.Password)
		notTrue(t, label+": extended by NUL", append(bytes.Clone(v.AuthString), 0), v.Password)

		// Every byte flipped, for one vector per rounds count (the
		// sweep costs a hash per byte); the first salt byte and the
		// first and last digest bytes for the others.
		positions := []int{7, 7 + cachingsha2.SaltLength, len(v.AuthString) - 1}
		bits := []byte{0x01, 0x20}
		if !sweptRounds[v.Rounds] {
			sweptRounds[v.Rounds] = true
			positions, bits = positions[:0], bits[:1]
			for i := range v.AuthString {
				positions = append(positions, i)
			}
		}
		for _, i := range positions {
			for _, bit := range bits {
				damaged := bytes.Clone(v.AuthString)
				damaged[i] ^= bit
				notTrue(t, label+": flipped byte", damaged, v.Password)
			}
		}
	}
}

// TestCachingSHA2RejectsMalformed: anything but the exact shape is
// ErrUnsupportedFormat, never true, even with the right password.
func TestCachingSHA2RejectsMalformed(t *testing.T) {
	const password = "Plain-Password-1"
	salt := []byte("abcdefghij0123456789")
	valid := cachingsha2.Hash(password, salt, 5000)
	if ok, err := cachingsha2.Verify(valid, password); !ok || err != nil {
		t.Fatalf("the baseline does not verify: %v, %v", ok, err)
	}
	edit := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(valid)) }
	set := func(i int, c byte) []byte { return edit(func(b []byte) []byte { b[i] = c; return b }) }
	for _, tc := range []struct {
		name string
		auth []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"prefix only", []byte("$A$005$")},
		{"sha256_password prefix", edit(func(b []byte) []byte { b[1] = '5'; return b })},
		{"lowercase prefix", set(1, 'a')},
		{"prefix B", set(1, 'B')},
		{"first $ missing", set(0, 'x')},
		{"second $ missing", set(2, 'x')},
		{"third $ missing", set(6, 'x')},
		{"non-hex rounds", set(5, 'G')},
		{"lowercase hex rounds", edit(func(b []byte) []byte { copy(b[3:6], "00a"); return b })},
		{"rounds 0x prefix", edit(func(b []byte) []byte { copy(b[3:6], "x05"); return b })},
		{"rounds 0", edit(func(b []byte) []byte { copy(b[3:6], "000"); return b })},
		{"rounds 4000", edit(func(b []byte) []byte { copy(b[3:6], "004"); return b })},
		{"rounds space", edit(func(b []byte) []byte { copy(b[3:6], " 05"); return b })},
		{"19 salt bytes", edit(func(b []byte) []byte { return append(b[:7+19], b[7+20:]...) })},
		{"21 salt bytes", edit(func(b []byte) []byte {
			return append(append(append([]byte{}, b[:7+20]...), 'z'), b[7+20:]...)
		})},
		{"short digest", valid[:len(valid)-1]},
		{"long digest", append(bytes.Clone(valid), '.')},
		{"$ in salt", set(10, '$')},
		{"NUL in salt", set(10, 0)},
		{"8-bit salt byte", set(10, 0x80|valid[10])},
		{"digest outside the alphabet", set(len(valid)-1, '+')},
		// The last character holds 4 bits: index 16 ('E') and above
		// cannot be a digest MySQL wrote.
		{"impossible final digest character E", set(len(valid)-1, 'E')},
		{"impossible final digest character z", set(len(valid)-1, 'z')},
		{"NUL in digest", set(len(valid)-5, 0)},
		{"trailing newline", append(bytes.Clone(valid[:len(valid)-1]), '\n')},
	} {
		ok, err := cachingsha2.Verify(tc.auth, password)
		if ok || err != cachingsha2.ErrUnsupportedFormat {
			t.Errorf("%s: Verify = %v, %v, want false, ErrUnsupportedFormat", tc.name, ok, err)
		}
		if _, err := cachingsha2.Rounds(tc.auth); err != cachingsha2.ErrUnsupportedFormat {
			t.Errorf("%s: Rounds error = %v, want ErrUnsupportedFormat", tc.name, err)
		}
	}
}

// TestCachingSHA2ErrorsCarryNoBytes: the only error is the sentinel, whose
// text names no byte of the input.
func TestCachingSHA2ErrorsCarryNoBytes(t *testing.T) {
	_, err := cachingsha2.Verify([]byte("$A$005$secret-salt-bytes-here"), "secret-password")
	if err != cachingsha2.ErrUnsupportedFormat {
		t.Fatalf("err = %v", err)
	}
	if bytes.Contains([]byte(err.Error()), []byte("secret")) {
		t.Fatalf("the error carries input bytes: %v", err)
	}
}

func TestCachingSHA2HashRefusesBadArguments(t *testing.T) {
	good := []byte("abcdefghij0123456789")
	for _, tc := range []struct {
		name   string
		salt   []byte
		rounds int
	}{
		{"short salt", good[:19], 5000},
		{"long salt", append(bytes.Clone(good), 'x'), 5000},
		{"$ in salt", append(bytes.Clone(good[:19]), '$'), 5000},
		{"NUL in salt", append(bytes.Clone(good[:19]), 0), 5000},
		{"8-bit salt", append(bytes.Clone(good[:19]), 0xff), 5000},
		{"rounds below", good, 4000},
		{"rounds above", good, cachingsha2.MaxRounds + 1000},
		{"rounds not a multiple", good, 5500},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: Hash did not panic", tc.name)
				}
			}()
			cachingsha2.Hash("p", tc.salt, tc.rounds)
		}()
	}
}

// fuzzSalt maps arbitrary bytes onto a 20-byte salt MySQL could draw.
func fuzzSalt(seed []byte) []byte {
	salt := make([]byte, cachingsha2.SaltLength)
	for i := range salt {
		var c byte = 'a'
		if len(seed) > 0 {
			c = seed[i%len(seed)] & 0x7f
		}
		if c == 0 || c == '$' {
			c = 'S'
		}
		salt[i] = c
	}
	return salt
}

// FuzzCachingSHA2: Verify(Hash(p, s, r), q) == (p == q), and Verify never
// panics on any input and is true only for a string Hash would produce for
// that password. The seed corpus runs in every `go test`.
func FuzzCachingSHA2(f *testing.F) {
	f.Add("password", "password", []byte("salt"), uint8(0), []byte("$A$005$abcdefghij0123456789"))
	f.Add("password", "passwore", []byte{1, 2, 3, '$', 0, 0x7f}, uint8(1), []byte{})
	f.Add("", "", []byte(nil), uint8(2), []byte("$A$00A$"))
	f.Add("pässwörd", "passwörd", []byte("\x80\xff$\x00"), uint8(3), bytes.Repeat([]byte{'$'}, 70))
	f.Add("it's", "it''s", []byte("q'\"\\"), uint8(0), []byte("$A$FFF$aaaaaaaaaaaaaaaaaaaa..........................................."))
	f.Add("x", "x\x00", []byte("x"), uint8(1), []byte("$5$abcdefghij0123456789$..........................................."))
	// A well-formed string but for its final character (index > 15).
	f.Add("p", "p", []byte("s"), uint8(0), []byte("$A$005$abcdefghij0123456789..........................................z"))
	f.Fuzz(func(t *testing.T, p, q string, saltSeed []byte, roundsSel uint8, raw []byte) {
		salt := fuzzSalt(saltSeed)
		rounds := cachingsha2.MinRounds + int(roundsSel%2)*cachingsha2.RoundsMultiplier
		auth := cachingsha2.Hash(p, salt, rounds)
		if len(auth) != cachingsha2.AuthStringLength {
			t.Fatalf("Hash returned %d bytes", len(auth))
		}
		ok, err := cachingsha2.Verify(auth, q)
		if err != nil {
			t.Fatalf("Verify(Hash(...)) error: %v", err)
		}
		if ok != (p == q) {
			t.Fatalf("Verify(Hash(%q), %q) = %v", p, q, ok)
		}
		if ok, err := cachingsha2.Verify(auth, p); !ok || err != nil {
			t.Fatalf("Verify(Hash(%q), %q) = %v, %v", p, p, ok, err)
		}

		// Arbitrary input: no panic, and true only for exactly the
		// string Hash produces. Rounds above the fuzz budget are
		// skipped after parsing, to keep each input cheap.
		r, err := cachingsha2.Rounds(raw)
		if err != nil {
			if ok, verr := cachingsha2.Verify(raw, p); ok || verr != cachingsha2.ErrUnsupportedFormat {
				t.Fatalf("malformed input: Verify = %v, %v", ok, verr)
			}
			return
		}
		if r > 20000 {
			return
		}
		if ok, err := cachingsha2.Verify(raw, p); err != nil || (ok && !bytes.Equal(raw, cachingsha2.Hash(p, raw[7:7+cachingsha2.SaltLength], r))) {
			t.Fatalf("Verify(raw) = %v, %v for a string Hash does not produce", ok, err)
		}
	})
}
