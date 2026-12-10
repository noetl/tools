#!/usr/bin/env bash
# Run tests/postgres_tls_live.rs against a throwaway TLS-only postgres:16.
#
# Generates a fresh test CA + server certificate for "localhost" (gen-certs.sh),
# starts a container with ssl=on and a pg_hba.conf that accepts only `hostssl`
# for the test database (plus `hostnossl` for the built-in "postgres" one),
# exports NOETL_PG_TLS_TEST_* and runs
#   cargo test --test postgres_tls_live -- --include-ignored
# The container and the generated keys are removed on exit.
#
# Requires a container engine (docker or podman; override with DOCKER=...),
# openssl and cargo.  Optional:
#   PG_TLS_PORT (default 55432)   host port to publish
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
if [ -n "${DOCKER:-}" ]; then
  docker="$DOCKER"
elif command -v docker >/dev/null 2>&1; then
  docker=docker
else
  docker=podman
fi
port="${PG_TLS_PORT:-55432}"
name="noetl-pg-tls-test-$$"
password="tls-test-p@ss/w:rd?#"
work="$(mktemp -d)"

cleanup() {
  "$docker" rm -f "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

"$here/gen-certs.sh" "$work" >/dev/null 2>&1
# TLS only for the test database; the built-in "postgres" database accepts
# only plaintext (hostnossl), so `sslmode=disable` can be checked positively.
hba='local     all       all                trust
hostssl   noetl     all  0.0.0.0/0     scram-sha-256
hostssl   noetl     all  ::/0          scram-sha-256
hostnossl postgres  all  0.0.0.0/0     scram-sha-256
hostnossl postgres  all  ::/0          scram-sha-256'

# The files travel as environment variables rather than a bind mount, so this
# works with any engine (a VM-backed one may not share the temp dir).  A root
# wrapper writes them out owned by postgres (the server refuses a key it does
# not own with mode 0600).  Absolute paths, because the entrypoint's temporary
# init server runs with the same settings.
# Passing the server key and password with -e makes them visible in `ps` and
# `inspect`; that is deliberate: both are throwaway values made for this run.
tls=/var/lib/postgresql/tls
"$docker" run -d --name "$name" \
  -e POSTGRES_USER=noetl \
  -e POSTGRES_PASSWORD="$password" \
  -e POSTGRES_DB=noetl \
  -e PG_TLS_CERT="$(cat "$work/server.pem")" \
  -e PG_TLS_KEY="$(cat "$work/server.key")" \
  -e PG_TLS_HBA="$hba" \
  -p "127.0.0.1:$port:5432" \
  --entrypoint sh \
  postgres:16 \
  -c "mkdir -p $tls \
      && printf '%s\n' \"\$PG_TLS_CERT\" > $tls/server.pem \
      && printf '%s\n' \"\$PG_TLS_KEY\" > $tls/server.key \
      && printf '%s\n' \"\$PG_TLS_HBA\" > $tls/pg_hba.conf \
      && chown -R postgres:postgres $tls && chmod 600 $tls/server.key \
      && unset PG_TLS_CERT PG_TLS_KEY PG_TLS_HBA \
      && exec docker-entrypoint.sh postgres -c ssl=on \
           -c ssl_cert_file=$tls/server.pem -c ssl_key_file=$tls/server.key \
           -c hba_file=$tls/pg_hba.conf" >/dev/null

echo "waiting for postgres ($name) ..."
ready=
for _ in $(seq 1 90); do
  # The entrypoint restarts the server after init; wait for the final one.
  if "$docker" logs "$name" 2>&1 | grep -q "PostgreSQL init process complete" &&
     "$docker" exec "$name" pg_isready -h 127.0.0.1 -U noetl >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
if [ -z "$ready" ]; then
  echo "postgres did not become ready; container log:" >&2
  "$docker" logs "$name" >&2 || true
  exit 1
fi

export NOETL_PG_TLS_TEST_HOST=localhost
export NOETL_PG_TLS_TEST_WRONG_HOST=127.0.0.1
export NOETL_PG_TLS_TEST_PORT="$port"
export NOETL_PG_TLS_TEST_USER=noetl
export NOETL_PG_TLS_TEST_PASSWORD="$password"
export NOETL_PG_TLS_TEST_DB=noetl
export NOETL_PG_TLS_TEST_PLAIN_DB=postgres
export NOETL_PG_TLS_TEST_CA="$work/ca.pem"

cd "$repo"
cargo test --test postgres_tls_live -- --include-ignored --nocapture "$@"
