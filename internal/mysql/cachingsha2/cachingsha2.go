// Package cachingsha2 checks a password against a MySQL caching_sha2_password
// authentication string (mysql.user.authentication_string) without logging
// in, by recomputing the stored hash in memory.
//
// The stored form is
//
//	$A$<rounds/1000 as 3 uppercase hex digits>$<20 salt bytes><43 digest characters>
//
// where the digest is SHA-256-crypt (Ulrich Drepper's "Unix crypt using
// SHA-256", as MySQL's my_crypt_genhash implements it with a 20-byte salt) of
// the password, encoded with the crypt alphabet. The package is a leaf: it
// uses only the standard library and keeps no state, so nothing it computes
// outlives the call.
//
// The only dangerous result is true for a wrong password. Parsing is strict
// (anything but the exact 70-byte shape is ErrUnsupportedFormat, never true),
// and the whole recomputed digest is compared in constant time.
package cachingsha2

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"
)

const (
	// SaltLength is the number of salt bytes MySQL stores.
	SaltLength = 20
	// DigestLength is the number of crypt-alphabet characters of the
	// encoded 32-byte SHA-256-crypt digest.
	DigestLength = 43
	// AuthStringLength is the full length of a stored authentication
	// string: "$A$", 3 hex digits, "$", salt and digest.
	AuthStringLength = 3 + 3 + 1 + SaltLength + DigestLength

	// RoundsMultiplier is the factor between the stored 3 hex digits and
	// the number of rounds.
	RoundsMultiplier = 1000
	// MinRounds and MaxRounds are the bounds of MySQL's
	// caching_sha2_password_digest_rounds (and of the stored field).
	MinRounds = 5000
	MaxRounds = 0xFFF * RoundsMultiplier
)

// ErrUnsupportedFormat reports an authentication string that is not a
// well-formed caching_sha2_password hash: another plugin's string, an empty
// one, a truncated or padded one, or a field out of range.
var ErrUnsupportedFormat = errors.New("cachingsha2: unsupported authentication string format")

// cryptAlphabet is the encoding alphabet of crypt(3).
const cryptAlphabet = "./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

var cryptAlphabetIndex = func() [256]bool {
	var in [256]bool
	for i := 0; i < len(cryptAlphabet); i++ {
		in[cryptAlphabet[i]] = true
	}
	return in
}()

// finalDigestChars is the alphabet of the digest's last character. The last
// group encodes 16 bits in three characters (encodeDigest), so the third
// carries only the top 4 bits: its index is below 16, and a string ending in
// any other character was not written by MySQL.
var finalDigestChars = cryptAlphabet[:16]

// parsed is a well-formed authentication string split into its fields. The
// slices alias the caller's input.
type parsed struct {
	rounds int
	salt   []byte
	digest []byte
}

// parse splits authString strictly. It never reads past the input and
// accepts exactly one shape.
func parse(authString []byte) (parsed, error) {
	if len(authString) != AuthStringLength {
		return parsed{}, ErrUnsupportedFormat
	}
	if authString[0] != '$' || authString[1] != 'A' || authString[2] != '$' || authString[6] != '$' {
		return parsed{}, ErrUnsupportedFormat
	}
	count := 0
	for _, c := range authString[3:6] {
		var v int
		switch {
		case c >= '0' && c <= '9':
			v = int(c - '0')
		case c >= 'A' && c <= 'F':
			// MySQL writes the count with %03X: lowercase is never
			// a string it stored.
			v = int(c-'A') + 10
		default:
			return parsed{}, ErrUnsupportedFormat
		}
		count = count<<4 | v
	}
	rounds := count * RoundsMultiplier
	if rounds < MinRounds || rounds > MaxRounds {
		return parsed{}, ErrUnsupportedFormat
	}
	salt := authString[7 : 7+SaltLength]
	for _, c := range salt {
		// MySQL's generate_user_salt draws 7-bit bytes and replaces
		// NUL and '$', which would end the salt in my_crypt_genhash.
		if c == 0 || c == '$' || c >= 0x80 {
			return parsed{}, ErrUnsupportedFormat
		}
	}
	digest := authString[7+SaltLength:]
	for _, c := range digest {
		if !cryptAlphabetIndex[c] {
			return parsed{}, ErrUnsupportedFormat
		}
	}
	if !strings.ContainsRune(finalDigestChars, rune(digest[DigestLength-1])) {
		return parsed{}, ErrUnsupportedFormat
	}
	return parsed{rounds: rounds, salt: salt, digest: digest}, nil
}

// Rounds returns the number of SHA-256 rounds authString was hashed with, so
// a caller can refuse to spend CPU on a string hashed with many more rounds
// than it budgets for. A malformed string returns ErrUnsupportedFormat.
func Rounds(authString []byte) (int, error) {
	p, err := parse(authString)
	if err != nil {
		return 0, err
	}
	return p.rounds, nil
}

// Verify reports whether password is the password authString was made from.
// A string that is not a well-formed caching_sha2_password hash returns
// false and ErrUnsupportedFormat. The returned error never carries any byte
// of authString or password.
//
// The cost is the string's rounds of SHA-256 (about a millisecond per 5,000
// rounds on one core); callers bound concurrency themselves.
func Verify(authString []byte, password string) (bool, error) {
	p, err := parse(authString)
	if err != nil {
		return false, err
	}
	var digest [DigestLength]byte
	encodeDigest(&digest, sha256Crypt([]byte(password), p.salt, p.rounds))
	match := subtle.ConstantTimeCompare(digest[:], p.digest) == 1
	clear(digest[:])
	return match, nil
}

// Hash returns the authentication string MySQL stores for password with the
// given salt and rounds. It is for tests and in-memory MySQL models; the
// operator never writes a hash. It panics when salt is not SaltLength bytes
// of the alphabet MySQL draws salts from, or rounds is not a multiple of
// RoundsMultiplier within [MinRounds, MaxRounds]: those are programming
// errors, not data.
func Hash(password string, salt []byte, rounds int) []byte {
	if len(salt) != SaltLength {
		panic(fmt.Sprintf("cachingsha2: salt is %d bytes, want %d", len(salt), SaltLength))
	}
	for _, c := range salt {
		if c == 0 || c == '$' || c >= 0x80 {
			panic("cachingsha2: salt byte outside MySQL's salt alphabet")
		}
	}
	if rounds < MinRounds || rounds > MaxRounds || rounds%RoundsMultiplier != 0 {
		panic(fmt.Sprintf("cachingsha2: rounds %d is not a multiple of %d in [%d, %d]",
			rounds, RoundsMultiplier, MinRounds, MaxRounds))
	}
	out := make([]byte, 0, AuthStringLength)
	out = fmt.Appendf(out, "$A$%03X$", rounds/RoundsMultiplier)
	out = append(out, salt...)
	var digest [DigestLength]byte
	encodeDigest(&digest, sha256Crypt([]byte(password), salt, rounds))
	return append(out, digest[:]...)
}

// sha256Crypt is steps 1-21 of Drepper's SHA-256-crypt, which MySQL's
// my_crypt_genhash implements with the salt length raised to 20. key is
// cleared before it returns.
func sha256Crypt(key, salt []byte, rounds int) [sha256.Size]byte {
	defer clear(key)
	h := sha256.New()

	// Digest B: key, salt, key.
	h.Write(key)
	h.Write(salt)
	h.Write(key)
	var b [sha256.Size]byte
	h.Sum(b[:0])

	// Digest A: key, salt, B for each byte of the key, then B or the key
	// for each bit of the key length.
	h.Reset()
	h.Write(key)
	h.Write(salt)
	n := len(key)
	for ; n > sha256.Size; n -= sha256.Size {
		h.Write(b[:])
	}
	h.Write(b[:n])
	for n = len(key); n > 0; n >>= 1 {
		if n&1 != 0 {
			h.Write(b[:])
		} else {
			h.Write(key)
		}
	}
	var a [sha256.Size]byte
	h.Sum(a[:0])

	// Byte sequence P: digest DP (the key once per key byte), repeated to
	// the key's length.
	h.Reset()
	for range key {
		h.Write(key)
	}
	var dp [sha256.Size]byte
	h.Sum(dp[:0])
	p := repeatTo(dp[:], len(key))

	// Byte sequence S: digest DS (the salt 16 + A[0] times), repeated to
	// the salt's length.
	h.Reset()
	for i := 0; i < 16+int(a[0]); i++ {
		h.Write(salt)
	}
	var ds [sha256.Size]byte
	h.Sum(ds[:0])
	s := repeatTo(ds[:], len(salt))

	// The rounds.
	c := a
	for i := 0; i < rounds; i++ {
		h.Reset()
		if i&1 != 0 {
			h.Write(p)
		} else {
			h.Write(c[:])
		}
		if i%3 != 0 {
			h.Write(s)
		}
		if i%7 != 0 {
			h.Write(p)
		}
		if i&1 != 0 {
			h.Write(c[:])
		} else {
			h.Write(p)
		}
		h.Sum(c[:0])
	}
	clear(b[:])
	clear(a[:])
	clear(dp[:])
	clear(p)
	return c
}

func repeatTo(block []byte, n int) []byte {
	out := make([]byte, n)
	for i := 0; i < n; i += len(block) {
		copy(out[i:], block)
	}
	return out
}

// digestOrder is the byte order of crypt(3)'s SHA-256 encoding: ten groups
// of three bytes, four characters each, then bytes 31 and 30 as three
// characters.
var digestOrder = [10][3]int{
	{0, 10, 20}, {21, 1, 11}, {12, 22, 2}, {3, 13, 23}, {24, 4, 14},
	{15, 25, 5}, {6, 16, 26}, {27, 7, 17}, {18, 28, 8}, {9, 19, 29},
}

func encodeDigest(out *[DigestLength]byte, d [sha256.Size]byte) {
	pos := 0
	put := func(b2, b1, b0 byte, n int) {
		w := uint32(b2)<<16 | uint32(b1)<<8 | uint32(b0)
		for ; n > 0; n-- {
			out[pos] = cryptAlphabet[w&0x3f]
			pos++
			w >>= 6
		}
	}
	for _, g := range digestOrder {
		put(d[g[0]], d[g[1]], d[g[2]], 4)
	}
	put(0, d[31], d[30], 3)
}
