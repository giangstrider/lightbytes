#!/usr/bin/env bash
# Schema-evolution rig (v0.4).
#
# DDL is never replicated by logical decoding — a changed Relation message is
# the only signal. This rig asserts the pipeline reacts correctly:
#   1. ADD COLUMN propagates automatically and new rows carry it
#   2. rows written before and after the change both survive (no epoch mixing)
#   3. DROP COLUMN on the source leaves the destination column and its data
#      intact rather than destroying it
#   4. repeated ADD/DROP churn does not corrupt anything
#
# Usage: PG_VERSION=17 tests/integration/run_ddl_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_ddl_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-ddl-src-$$"
DST="lb-ddl-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15371}
DST_PORT=${DST_PORT:-15372}
WORKDIR=$(mktemp -d)

cleanup() {
  # -v removes each container's anonymous data volume too. Without it every rig run
  # leaves a Postgres or MySQL data directory behind: 416 of them, 34.5 GB, was enough
  # to make every subsequent rig fail with "postgres never became ready" — which reads
  # as a broken pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }

docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null
for c in "${SRC}" "${DST}"; do
  for i in $(seq 1 60); do
    # Over TCP, never the unix socket: the entrypoint runs its initdb server with
    # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
    # on the port the pipeline actually connects to.
    docker exec "$c" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
    [ "$i" = 60 ] && { echo "postgres $c never became ready"; exit 1; }
    sleep 1
  done
done

say "provisioning"
src_psql <<'SQL'
CREATE TABLE public.items (id bigint PRIMARY KEY, name text);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.items;
SELECT pg_create_logical_replication_slot('lightbytes_ddl','pgoutput');
INSERT INTO public.items SELECT g, 'name-'||g FROM generate_series(1,50) g;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_ddl"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"
[tables]
include = ["public.*"]
TOML

replicate() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null; }

expect() {
  local label=$1 query=$2 want=$3 got
  got=$(dst_psql -tAc "${query}")
  if [ "${got}" != "${want}" ]; then
    echo "FAIL ${label}: expected '${want}', got '${got}'"
    exit 1
  fi
  echo "   ${label}: ${got}"
}

say "1) baseline replication"
replicate
expect "rows replicated" "SELECT count(*) FROM public.items" "50"

say "2) ADD COLUMN propagates automatically"
src_psql <<'SQL'
ALTER TABLE public.items ADD COLUMN price numeric(10,2);
ALTER TABLE public.items ADD COLUMN tag text DEFAULT 'none';
INSERT INTO public.items SELECT g, 'name-'||g, g*1.5, 'tag-'||g FROM generate_series(51,80) g;
UPDATE public.items SET price = 9.99 WHERE id <= 10;
SQL
replicate
expect "column price exists" \
  "SELECT count(*) FROM information_schema.columns WHERE table_name='items' AND column_name='price'" "1"
expect "column tag exists" \
  "SELECT count(*) FROM information_schema.columns WHERE table_name='items' AND column_name='tag'" "1"
expect "total rows" "SELECT count(*) FROM public.items" "80"
expect "new rows carry new columns" \
  "SELECT count(*) FROM public.items WHERE id BETWEEN 51 AND 80 AND price IS NOT NULL AND tag IS NOT NULL" "30"
expect "pre-change rows updated through the new schema" \
  "SELECT count(*) FROM public.items WHERE id <= 10 AND price = 9.99" "10"
expect "untouched pre-change rows still present" \
  "SELECT count(*) FROM public.items WHERE id BETWEEN 11 AND 50" "40"

say "3) DROP COLUMN on the source keeps destination data"
before=$(dst_psql -tAc "SELECT count(*) FROM public.items WHERE tag IS NOT NULL")
src_psql <<'SQL'
ALTER TABLE public.items DROP COLUMN tag;
INSERT INTO public.items SELECT g, 'name-'||g, g*2.0 FROM generate_series(81,100) g;
SQL
replicate
expect "dropped column retained on target" \
  "SELECT count(*) FROM information_schema.columns WHERE table_name='items' AND column_name='tag'" "1"
expect "its existing data survived" "SELECT count(*) FROM public.items WHERE tag IS NOT NULL" "${before}"
expect "replication continued past the drop" "SELECT count(*) FROM public.items" "100"

say "4) ADD/DROP churn stays consistent"
for i in 1 2 3; do
  src_psql -c "ALTER TABLE public.items ADD COLUMN churn_${i} int;" >/dev/null
  src_psql -c "INSERT INTO public.items (id, name, price, churn_${i}) VALUES (${i}000, 'churn', 1.0, ${i});" >/dev/null
  replicate
  src_psql -c "ALTER TABLE public.items DROP COLUMN churn_${i};" >/dev/null
  src_psql -c "UPDATE public.items SET name = 'churn-updated' WHERE id = ${i}000;" >/dev/null
  replicate
done
expect "churn rows present" "SELECT count(*) FROM public.items WHERE name = 'churn-updated'" "3"
expect "final row count" "SELECT count(*) FROM public.items" "103"

# Common columns must match exactly; the destination legitimately keeps extras.
s=$(src_psql -tAc "SELECT md5(string_agg(id||'|'||coalesce(name,'~')||'|'||coalesce(price::text,'~'), ',' ORDER BY id)) FROM public.items")
d=$(dst_psql -tAc "SELECT md5(string_agg(id||'|'||coalesce(name,'~')||'|'||coalesce(price::text,'~'), ',' ORDER BY id)) FROM public.items")
if [ "$s" != "$d" ]; then
  echo "FAIL: common columns diverged"
  echo "  source: $s"
  echo "  target: $d"
  exit 1
fi
echo "   common columns identical: $s"

say "DDL rig passed for postgres:${PG_VERSION}"
