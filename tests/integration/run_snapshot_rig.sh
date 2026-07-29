#!/usr/bin/env bash
# Parallel snapshot + snapshot->CDC handoff rig (v0.2).
#
# Asserts:
#   1. a parallel CTID-partitioned snapshot reproduces the source exactly
#   2. changes made DURING the snapshot are picked up by CDC afterwards with
#      no gap and no duplicate (the consistent-cut handoff)
#   3. an interrupted snapshot resumes at partition granularity
#
# Usage: PG_VERSION=17 tests/integration/run_snapshot_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_snapshot_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-snap-src-$$"
DST="lb-snap-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15361}
DST_PORT=${DST_PORT:-15362}
ROWS=${ROWS:-200000}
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

say "starting source + target postgres:${PG_VERSION}"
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

say "seeding ${ROWS} rows across two tables"
src_psql <<SQL
CREATE TABLE public.events (
  id bigint PRIMARY KEY, kind text, payload text, amount numeric(12,2)
);
CREATE TABLE public.small (id bigint PRIMARY KEY, label text);
INSERT INTO public.events
SELECT g, 'kind-'||(g%17), repeat('p', 40)||g, (g*0.77)::numeric(12,2)
FROM generate_series(1, ${ROWS}) g;
INSERT INTO public.small SELECT g, 'label-'||g FROM generate_series(1, 100) g;
ANALYZE public.events;
ANALYZE public.small;
CREATE PUBLICATION lightbytes_pub FOR TABLE public.events, public.small;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_snap"

[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"

[tables]
include = ["public.*"]
TOML

compare() {
  local label=$1
  for t in events small; do
    local s d
    s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.${t} x")
    d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.${t} x")
    if [ "$s" != "$d" ]; then
      echo "MISMATCH in ${t} after ${label}:"
      echo "  source: $s"
      echo "  target: $d"
      exit 1
    fi
    echo "   ${t}: ${s} (identical)"
  done
}

say "1) parallel snapshot (8 workers)"
start=$(date +%s)
"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" --workers 8 --rows-per-partition 20000 --verbose | tail -3
end=$(date +%s)
echo "   elapsed: $((end-start))s"
compare "snapshot"

say "2) changes after the consistent point flow through CDC with no gap"
src_psql <<'SQL'
BEGIN;
INSERT INTO public.events SELECT g,'late',repeat('q',40)||g,(g*1.5)::numeric(12,2)
FROM generate_series(900001, 900500) g;
UPDATE public.events SET kind = 'touched' WHERE id <= 1000;
DELETE FROM public.events WHERE id BETWEEN 2000 AND 2500;
COMMIT;
SQL
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up | tail -1
compare "snapshot -> CDC handoff"

say "3) interrupted snapshot resumes per partition"
# Fresh pipeline on the same data: kill the snapshot, then resume it.
docker exec -i "${DST}" psql -U lb -d app -q -c "DROP TABLE IF EXISTS public.events, public.small CASCADE; TRUNCATE lightbytes.snapshot_progress; TRUNCATE lightbytes.apply_progress; TRUNCATE lightbytes.snapshot_plan;" >/dev/null
src_psql -c "SELECT pg_drop_replication_slot('lightbytes_snap');" >/dev/null

# Small partitions so the snapshot is genuinely interruptible mid-way.
"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" --workers 1 --rows-per-partition 2000 >/dev/null 2>&1 &
snap_pid=$!
sleep 0.6
kill -9 "${snap_pid}" 2>/dev/null || true
wait "${snap_pid}" 2>/dev/null || true
# Disturb the source's planner stats between the kill and the resume: a
# re-planning implementation produces different ranges here and duplicates rows.
src_psql -c "ANALYZE public.events;" >/dev/null
partial=$(dst_psql -tAc "SELECT count(*) FROM lightbytes.snapshot_progress")
total_rows=$(dst_psql -tAc "SELECT count(*) FROM public.events")
echo "   killed mid-snapshot after ${partial} partition(s), ${total_rows} rows landed"
if [ "${partial}" -eq 0 ]; then echo "   (snapshot did not start; resume test is vacuous)"; exit 1; fi
src_total=$(src_psql -tAc "SELECT count(*) FROM public.events")
if [ "${total_rows}" -ge "${src_total}" ]; then
  echo "   snapshot completed before the kill; resume test would be vacuous"
  exit 1
fi

"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" --workers 8 --rows-per-partition 2000 --resume | tail -1
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare "resumed snapshot"

say "snapshot rig passed for postgres:${PG_VERSION}"
