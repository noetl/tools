# Postgres TLS test fixtures

Certificates only. No private keys are committed: the keys were generated for
this purpose, used once to sign, and deleted. They belong to no real system.

| file           | what                                                              |
|----------------|-------------------------------------------------------------------|
| `ca.pem`       | self-signed test CA (EC P-256, 100 years)                         |
| `other-ca.pem` | an unrelated second CA, for "untrusted root" checks               |
| `server.pem`   | server certificate issued by `ca.pem`, CN and SAN `DNS:localhost` only (no IP SAN, so `127.0.0.1` is a "wrong host") |

They were made with `./gen-certs.sh <dir>`, keeping only the three `.pem`
files. The unit tests in `src/tools/postgres_tls.rs` use them to check that
`verify-full` checks chain + hostname, `verify-ca` checks the chain only, and
`prefer` / `require` check nothing.

## Live test

`./run-live.sh` generates a fresh PKI (keys included, in a temp dir), starts
`postgres:16` with `ssl=on` and a `pg_hba.conf` that only has `hostssl` lines,
exports the `NOETL_PG_TLS_TEST_*` variables and runs

    cargo test --test postgres_tls_live -- --include-ignored

then removes the container and the temp dir. Needs docker (or
`DOCKER=podman`), openssl and cargo. The host port defaults to 55432
(`PG_TLS_PORT`).
