# caching_sha2_password golden vectors

`vectors.json` holds `mysql.user.authentication_string` values that a real
MySQL server stored for accounts created with the operator's own renderers
(`renderOwnerUserStatements` and `renderTenantUserStatements` in
`internal/controller/mysqldatabase_sql.go`). `TestCachingSHA2GoldenVectors`
and `TestCachingSHA2NegativeVectors` in this package read it.

Each vector records the account's host, the digest rounds, the password, the
stored string (base64: the salt is arbitrary 7-bit bytes) and near-miss wrong
passwords that a real login to the same account refused. The cases cover
quotes, backslashes, non-ASCII text, passwords of 1, 32, 33, 65 and 256 bytes,
both renderers, two hosts per account, and 5,000 and 10,000 rounds (10,000 is
the MySQL 9 default). `otherPlugins` holds a `sha256_password` string, which
must never parse.

Never edit the file by hand. Regenerate it from a real server with docker:

```bash
BLOODRAVEN_MYSQL_NATIVE_TEST=1 BLOODRAVEN_UPDATE_VECTORS=1 \
  go test ./internal/controller -run TestTenantVerifyNativeCachingSHA2Vectors -v -count=1
```

`BLOODRAVEN_MYSQL_NATIVE_IMAGE` selects another image (default: the operator's
default MySQL image). Without `BLOODRAVEN_UPDATE_VECTORS=1` the test only
checks freshly created accounts: `cachingsha2.Verify` must agree with a real
login, for the right password and for every near miss, on every row.

Regenerate when the default MySQL image moves to a new major version or the
renderers change how they write passwords, and commit the result with the
change. Every run draws new salts, so the file changes completely each time.
