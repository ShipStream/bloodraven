package cachingsha2

import "testing"

// TestSHA256CryptPublishedVectors pins the SHA-256-crypt core to the test
// vectors of Drepper's specification (the 16-byte salts there; MySQL only
// raises the salt length to 20), independently of any MySQL capture.
func TestSHA256CryptPublishedVectors(t *testing.T) {
	for _, tc := range []struct {
		key, salt string
		rounds    int
		want      string
	}{
		// "$5$saltstring$5B8vYYiY.CVt1RlTTf8KbXBH3hsxY/GNooZaBBGWEc5"
		{"Hello world!", "saltstring", 5000, "5B8vYYiY.CVt1RlTTf8KbXBH3hsxY/GNooZaBBGWEc5"},
		// "$5$rounds=10000$saltstringsaltstring$3xv.VbSHBb41AL9AvLeujZkZRBAwqFMz2.opqey6IcA"
		// (the salt is truncated to 16 bytes by the specification)
		{"Hello world!", "saltstringsaltst", 10000, "3xv.VbSHBb41AL9AvLeujZkZRBAwqFMz2.opqey6IcA"},
		// "$5$rounds=5000$toolongsaltstring$Un/5jzAHMgOGZ5.mWJpuVolil07guHPvOW8mGRcvxa5"
		{"This is just a test", "toolongsaltstrin", 5000, "Un/5jzAHMgOGZ5.mWJpuVolil07guHPvOW8mGRcvxa5"},
		// "$5$rounds=1400$anotherlongsaltstring$Rx.j8H.h8HjEDGomFU8bDkXm3XIUnzyxf12oP84Bnq1"
		{"a very much longer text to encrypt.  This one even stretches over morethan one line.",
			"anotherlongsalts", 1400, "Rx.j8H.h8HjEDGomFU8bDkXm3XIUnzyxf12oP84Bnq1"},
	} {
		var got [DigestLength]byte
		encodeDigest(&got, sha256Crypt([]byte(tc.key), []byte(tc.salt), tc.rounds))
		if string(got[:]) != tc.want {
			t.Errorf("sha256crypt(%q, %q, %d) = %s, want %s", tc.key, tc.salt, tc.rounds, got[:], tc.want)
		}
	}
}
