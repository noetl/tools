# Postgres TLS test fixtures

Certificates only. No private keys are committed: the keys were generated for
this purpose, used once to sign, and deleted. They belong to no real system.

| file           | what                                                              |
|----------------|-------------------------------------------------------------------|
| `ca.pem`       | self-signed test CA (EC P-256, valid 2020-01-01 to 2120-01-01)    |
| `other-ca.pem` | an unrelated second CA, for "untrusted root" checks               |
| `server.pem`   | server certificate issued by `ca.pem`, CN and SAN `DNS:localhost` only (no IP SAN, so `127.0.0.1` is a "wrong host") |
| `server-ip.pem` | server certificate issued by `ca.pem`, SAN `IP:127.0.0.1` only   |

They were made with `./gen-certs.sh <dir>`, keeping only the four `.pem`
files. notBefore is backdated to 2020 so a slow clock does not reject them. The unit tests in `src/tools/postgres_tls.rs` use them to check that
`verify-full` checks chain + hostname (DNS and IP SANs), `verify-ca` checks the chain only, and
`prefer` / `require` check nothing.

## Live test

`./run-live.sh` generates a fresh PKI (keys included, in a temp dir), starts
`postgres:16` with `ssl=on` and a `pg_hba.conf` that only has `hostssl` lines,
exports the `NOETL_PG_TLS_TEST_*` variables and runs

    cargo test --test postgres_tls_live -- --include-ignored

then removes the container and the temp dir. Needs a container engine
(docker or podman; pick one with `DOCKER=...`), openssl and cargo. The host
port defaults to 55432 (`PG_TLS_PORT`).
