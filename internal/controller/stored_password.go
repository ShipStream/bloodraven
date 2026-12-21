package controller

import (
	"context"

	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// storedPasswordUnsure says why verifyStoredPassword could not decide
// whether a stored hash is a password's. The zero value means it decided.
type storedPasswordUnsure int

const (
	storedPasswordDecided storedPasswordUnsure = iota
	// storedPasswordOtherPlugin: the account does not use
	// caching_sha2_password, the only plugin the operator verifies.
	storedPasswordOtherPlugin
	// storedPasswordTooLong: the password is longer than
	// tenantMaxVerifiedPasswordLen, which MySQL cannot have stored.
	storedPasswordTooLong
	// storedPasswordUnparsed: the authentication_string is not a
	// caching_sha2_password hash the operator parses.
	storedPasswordUnparsed
	// storedPasswordTooManyRounds: the hash has more rounds than
	// tenantMaxVerifiedRounds, which the operator does not spend.
	storedPasswordTooManyRounds
)

// String is the reason as logs and Events name it. It never includes a
// value from the server or the Secret.
func (u storedPasswordUnsure) String() string {
	switch u {
	case storedPasswordDecided:
		return ""
	case storedPasswordOtherPlugin:
		return "the account does not use caching_sha2_password"
	case storedPasswordTooLong:
		return "the Secret's password is longer than the operator verifies"
	case storedPasswordUnparsed:
		return "the stored hash is not one the operator parses"
	case storedPasswordTooManyRounds:
		return "the stored hash has more rounds than the operator computes"
	}
	return "unknown"
}

// verifyStoredPassword reports whether plugin and authString, an account's
// mysql.user columns, store password. It never logs in: the hash is
// recomputed from the stored salt and rounds, under the process-wide hash
// slot. unsure is not storedPasswordDecided when it cannot decide (match is
// then false); err is the context's error while waiting for the slot.
//
// The tenant verifier (checkPassword) and the one-time credential encoding
// migration (credential_encoding.go) share it, so both apply the same
// bounds on what the operator hashes.
func verifyStoredPassword(ctx context.Context, plugin string, authString []byte, password string) (match bool, unsure storedPasswordUnsure, err error) {
	if plugin != "caching_sha2_password" {
		return false, storedPasswordOtherPlugin, nil
	}
	if len(password) > tenantMaxVerifiedPasswordLen {
		return false, storedPasswordTooLong, nil
	}
	rounds, err := cachingsha2.Rounds(authString)
	if err != nil {
		return false, storedPasswordUnparsed, nil
	}
	if rounds > tenantMaxVerifiedRounds {
		return false, storedPasswordTooManyRounds, nil
	}
	var verr error
	if err := withHashSlot(ctx, func() { match, verr = tenantPasswordVerifier(authString, password) }); err != nil {
		return false, storedPasswordDecided, err
	}
	if verr != nil {
		return false, storedPasswordUnparsed, nil
	}
	return match, storedPasswordDecided, nil
}
