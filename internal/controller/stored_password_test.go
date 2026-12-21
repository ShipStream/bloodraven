package controller

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// The tenant verifier and the credential encoding check share
// verifyStoredPassword; the tenant verdicts and finding texts are the ones
// checkPassword gave before the refactor.
func TestVerifyStoredPasswordSharedWithCheckPassword(t *testing.T) {
	const pw = `t\e'nant`
	salt := []byte("abcdefghijklmnopqrst")
	good := cachingsha2.Hash(pw, salt, 5000)
	tooManyRounds := (tenantMaxVerifiedRounds/cachingsha2.RoundsMultiplier + 1) * cachingsha2.RoundsMultiplier
	cases := []struct {
		name     string
		plugin   string
		auth     []byte
		password string

		match    bool
		unsure   storedPasswordUnsure
		verdict  tenantVerdict
		findings []string
	}{
		{"match", "caching_sha2_password", good, pw, true, storedPasswordDecided, verdictVerified, nil},
		{"mismatch", "caching_sha2_password", cachingsha2.Hash("other", salt, 5000), pw, false, storedPasswordDecided,
			verdictDrift, []string{"password: acme does not have the Secret's password"}},
		{"doubled backslash is a mismatch", "caching_sha2_password", cachingsha2.Hash(doubledBackslashes(pw), salt, 5000), pw,
			false, storedPasswordDecided, verdictDrift, []string{"password: acme does not have the Secret's password"}},
		{"other plugin", "mysql_native_password", good, pw, false, storedPasswordOtherPlugin,
			verdictInconclusive, []string{"plugin (inconclusive): acme uses another authentication plugin"}},
		{"password too long", "caching_sha2_password", good, strings.Repeat("x", tenantMaxVerifiedPasswordLen+1), false,
			storedPasswordTooLong, verdictInconclusive, []string{"password (inconclusive): the Secret's password for acme is longer than 256 bytes"}},
		{"unparsed hash", "caching_sha2_password", []byte("*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9"), pw, false,
			storedPasswordUnparsed, verdictInconclusive, []string{"password (inconclusive): acme has a stored hash the operator does not parse"}},
		{"rounds above the bound", "caching_sha2_password", cachingsha2.Hash(pw, salt, tooManyRounds), pw, false,
			storedPasswordTooManyRounds, verdictInconclusive, []string{"password (inconclusive): acme has a stored hash with more than 50000 rounds"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			match, unsure, err := verifyStoredPassword(context.Background(), tc.plugin, tc.auth, tc.password)
			if err != nil || match != tc.match || unsure != tc.unsure {
				t.Fatalf("verifyStoredPassword = %v, %v, %v; want %v, %v", match, unsure, err, tc.match, tc.unsure)
			}
			if tc.unsure != storedPasswordDecided && tc.unsure.String() == "" {
				t.Fatal("an undecided result has no reason")
			}
			v := &verification{}
			a := &snapshotAccount{plugin: tc.plugin, authString: tc.auth}
			if err := v.checkPassword(context.Background(), a, tenantDesiredPrincipal{password: tc.password}, "acme"); err != nil {
				t.Fatal(err)
			}
			res := v.result()
			if res.verdict != tc.verdict || !slices.Equal(res.findings, tc.findings) {
				t.Fatalf("checkPassword = %s %q; want %s %q", res.verdict, res.findings, tc.verdict, tc.findings)
			}
		})
	}
	// A cancelled context while waiting for the hash slot is an error,
	// never a verdict.
	tenantHashSlots <- struct{}{}
	defer func() { <-tenantHashSlots }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := verifyStoredPassword(ctx, "caching_sha2_password", good, pw); err == nil {
		t.Fatal("verifyStoredPassword decided without the hash slot")
	}
}
