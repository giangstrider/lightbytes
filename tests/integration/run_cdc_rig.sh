#!/usr/bin/env bash
# End-to-end Pg -> Pg CDC rig (v0.1 exit criterion).
#
# Boots two Postgres containers (source with wal_level=logical, target),
# generates a workload exercising insert/update/delete, TOAST, NULLs and
# multi-transaction batches, replicates it, and asserts the target is
# row-for-row identical to the source.
#
# Then it does it again with restarts: the pipeline is killed (SIGKILL) mid
# stream repeatedly and restarted, and the same equality must hold — zero
# loss, zero duplicates. That is the exactly-once claim, tested rather than
# asserted.
#
# Usage: PG_VERSION=17 tests/integration/run_cdc_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=$(cd "$(dirname "${1:?usage: run_cdc_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-cdc-src-$$"
DST="lb-cdc-dst-$$"
SRC_PORT=${SRC_PORT:-54331}
DST_PORT=${DST_PORT:-54332}
RESTARTS=${RESTARTS:-5}
WORKDIR=$(mktemp -d)

cleanup() {
  docker rm -f "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }

say "starting source + target postgres:${PG_VERSION}"
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null

for c in "${SRC}" "${DST}"; do
  for i in $(seq 1 60); do
    docker exec "$c" psql -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
    [ "$i" = 60 ] && { echo "postgres $c never became ready"; exit 1; }
    sleep 1
  done
done

say "provisioning source schema"
src_psql <<'SQL'
CREATE TABLE public.users (
  id          bigint PRIMARY KEY,
  email       text,
  score       int,
  -- big enough to be TOASTed, so UPDATEs that leave it alone exercise the
  -- unchanged-TOAST path rather than resending it
  bio         text,
  updated_at  timestamptz
);
CREATE TABLE public.orders (
  id       bigint PRIMARY KEY,
  user_id  bigint,
  total    numeric(12,2),
  note     text
);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.users, public.orders;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_cdc"

[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"

[tables]
include = ["public.*"]
TOML

# Create the slot up-front so changes made before the first run are captured.
say "creating replication slot"
src_psql -c "SELECT pg_create_logical_replication_slot('lightbytes_cdc','pgoutput');" >/dev/null

replicate() {
  "${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up "$@"
}

compare() {
  local label=$1
  for t in users orders; do
    local s d
    s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text, '|' ORDER BY x.id)),'-') FROM public.${t} x")
    d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text, '|' ORDER BY x.id)),'-') FROM public.${t} x")
    if [ "$s" != "$d" ]; then
      echo "MISMATCH in ${t} after ${label}:"
      echo "  source: $s"
      echo "  target: $d"
      src_psql -c "SELECT * FROM public.${t} ORDER BY id LIMIT 20"
      dst_psql -c "SELECT * FROM public.${t} ORDER BY id LIMIT 20" || true
      exit 1
    fi
    echo "   ${t}: ${s} (identical)"
  done
}

say "1) initial workload: inserts, updates, deletes, NULLs, multi-row transactions"
src_psql <<'SQL'
INSERT INTO public.users
SELECT g, 'user'||g||'@x.io', g % 100, repeat('bio-', 600) || g, now()
FROM generate_series(1, 500) g;

INSERT INTO public.orders
SELECT g, (g % 500) + 1, (g * 1.37)::numeric(12,2), CASE WHEN g % 7 = 0 THEN NULL ELSE 'note '||g END
FROM generate_series(1, 800) g;

BEGIN;
UPDATE public.users SET score = score + 1000 WHERE id % 5 = 0;
UPDATE public.users SET email = NULL WHERE id % 11 = 0;
DELETE FROM public.orders WHERE id % 13 = 0;
COMMIT;
SQL
replicate --verbose
compare "initial workload"

say "2) unchanged-TOAST: update non-TOAST columns only, bio must survive intact"
src_psql <<'SQL'
UPDATE public.users SET score = score + 1, updated_at = now() WHERE id <= 100;
SQL
replicate
compare "toast-preserving updates"
# Belt and braces: prove the large value is really still there, not NULL.
toast_nulls=$(dst_psql -tAc "SELECT count(*) FROM public.users WHERE bio IS NULL OR length(bio) < 100")
if [ "${toast_nulls}" != "0" ]; then
  echo "unchanged-TOAST values were lost on ${toast_nulls} row(s)"
  exit 1
fi
echo "   all TOAST values preserved"

say "3) crash recovery: ${RESTARTS} SIGKILLs mid-stream, then catch up"
src_psql <<'SQL'
INSERT INTO public.users
SELECT g, 'late'||g||'@x.io', g, repeat('bio-', 600) || g, now()
FROM generate_series(1001, 3000) g;
UPDATE public.users SET score = score * 2 WHERE id BETWEEN 1001 AND 2000;
DELETE FROM public.users WHERE id BETWEEN 2500 AND 2700;
SQL

for i in $(seq 1 "${RESTARTS}"); do
  "${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" &
  pid=$!
  # Let it get into the middle of applying, then kill it the hard way.
  sleep $(awk -v i="$i" 'BEGIN{print 0.3 + (i % 3) * 0.4}')
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  echo "   restart ${i}: killed mid-stream"
done

replicate
compare "5 hard kills"

say "4) replay safety: run again with nothing new — must be a no-op"
out=$(replicate)
echo "   ${out}"
compare "redundant run"

say "5) post-crash workload continues cleanly"
src_psql <<'SQL'
BEGIN;
INSERT INTO public.orders SELECT g, 1, g::numeric(12,2), 'after crash' FROM generate_series(5000, 5200) g;
UPDATE public.orders SET total = total + 1 WHERE id > 5100;
COMMIT;
SQL
replicate
compare "post-crash workload"

say "CDC rig passed for postgres:${PG_VERSION} (${RESTARTS} hard restarts, zero loss, zero dupes)"
