#!/usr/bin/env bash
# Live-Postgres rig for `lightbytes check` (M0 exit criterion).
#
# Boots a disposable Postgres container (version from PG_VERSION, default 17)
# with wal_level=logical, provisions a publication + tables covering the
# preflight surface (good tables, one with no PK, one excluded), then asserts:
#   1. check PASSES against a correctly provisioned source+sink
#   2. check FAILS with exit 12 (source_privilege) when a published table
#      lacks a replica identity
#   3. check FAILS with exit 11 (source_connectivity) for an unreachable DSN
#
# Usage: PG_VERSION=16 tests/integration/run_check_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=${1:?usage: run_check_rig.sh <path-to-lightbytes-binary>}
PG_VERSION=${PG_VERSION:-17}
CONTAINER="lb-rig-pg${PG_VERSION}-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
PORT=${PG_PORT:-15329}
WORKDIR=$(mktemp -d)

cleanup() {
  # -v removes each container's anonymous data volume too. Without it every rig run
  # leaves a Postgres or MySQL data directory behind: 416 of them, 34.5 GB, was enough
  # to make every subsequent rig fail with "postgres never became ready" — which reads
  # as a broken pipeline rather than a full disk.
  docker rm -f -v "${CONTAINER}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }

say "starting postgres:${PG_VERSION} (wal_level=logical) on :${PORT}"
docker run -d --name "${CONTAINER}" \
  -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${PORT}:5432" \
  "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null

for i in $(seq 1 60); do
  if docker exec "${CONTAINER}" psql -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1; then break; fi
  [ "$i" = 60 ] && { echo "postgres did not become ready"; exit 1; }
  sleep 1
done

say "provisioning schema + publication"
docker exec -i "${CONTAINER}" psql -U lb -d app -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE public.users (id bigint PRIMARY KEY, email text, payload text);
CREATE TABLE public.orders (id bigint PRIMARY KEY, user_id bigint, total numeric);
CREATE TABLE public.audit_log (id bigserial PRIMARY KEY, entry jsonb);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.users, public.orders;
SQL

DSN="postgres://lb:lb@127.0.0.1:${PORT}/app"
CONFIG="${WORKDIR}/rig.toml"
cat > "${CONFIG}" <<TOML
[source.postgres]
dsn         = "${DSN}"
publication = "lightbytes_pub"
slot        = "lightbytes_rig"

[sink.postgres]
dsn = "${DSN}"

[tables]
include = ["public.*"]
exclude = ["public.audit_log"]
TOML

say "1) check passes against a healthy source"
out=$("${LIGHTBYTES_BIN}" check --config "${CONFIG}")
echo "${out}"
# A preflight whose detail quotes a raw server error is a bug in the preflight,
# not a finding about the source — and because most preflights only warn, it
# passes unnoticed. The heartbeat check shipped exactly like that on PG17, where
# pg_logical_emit_message grew a fourth argument and a hardcoded signature no
# longer resolved.
if echo "${out}" | grep -q "ERROR:"; then
  echo "a preflight leaked a raw server error:"
  echo "${out}" | grep "ERROR:"
  exit 1
fi
echo "   no preflight leaked a server error"

say "2) check fails (exit 12) when a published table loses its replica identity"
docker exec -i "${CONTAINER}" psql -U lb -d app -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE public.no_pk_events (at timestamptz, note text);
ALTER PUBLICATION lightbytes_pub ADD TABLE public.no_pk_events;
SQL
set +e
"${LIGHTBYTES_BIN}" check --config "${CONFIG}"
rc=$?
set -e
if [ "${rc}" -ne 12 ]; then
  echo "expected exit 12 (source_privilege), got ${rc}"
  exit 1
fi
echo "   got expected exit code 12"
docker exec "${CONTAINER}" psql -U lb -d app \
  -c "ALTER PUBLICATION lightbytes_pub DROP TABLE public.no_pk_events;" >/dev/null

say "3) check fails (exit 11) for an unreachable source"
BAD_CONFIG="${WORKDIR}/bad.toml"
sed "s|127.0.0.1:${PORT}|127.0.0.1:1|" "${CONFIG}" > "${BAD_CONFIG}"
set +e
"${LIGHTBYTES_BIN}" check --config "${BAD_CONFIG}"
rc=$?
set -e
if [ "${rc}" -ne 11 ]; then
  echo "expected exit 11 (source_connectivity), got ${rc}"
  exit 1
fi
echo "   got expected exit code 11"

say "rig passed for postgres:${PG_VERSION}"
