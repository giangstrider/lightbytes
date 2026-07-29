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
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15331}
DST_PORT=${DST_PORT:-15332}
RESTARTS=${RESTARTS:-5}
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
    # Over TCP, never the unix socket: the entrypoint runs its initdb server with
    # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
    # on the port the pipeline actually connects to.
    docker exec "$c" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
    [ "$i" = 60 ] && { echo "postgres $c never became ready"; exit 1; }
    sleep 1
  done
done

say "provisioning source schema"
src_psql <<'SQL'
-- Incompressible filler. Size alone does NOT make a value TOAST out of line:
-- Postgres compresses first, and a repetitive 2400-char string compresses to
-- ~41 bytes and stays in the main tuple, in which case pgoutput resends it in
-- full on every UPDATE and the unchanged-TOAST path is never taken. Hex digest
-- soup does not compress, so the value really does go external.
CREATE FUNCTION public.big_text(seed bigint) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT string_agg(md5(seed::text || g::text), '') FROM generate_series(1, 200) g $$;

CREATE TABLE public.users (
  id          bigint PRIMARY KEY,
  email       text,
  score       int,
  -- stored out of line, so UPDATEs that leave it alone exercise the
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
SELECT g, 'user'||g||'@x.io', g % 100, public.big_text(g), now()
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
# First prove the fixture actually produces the state under test. A value that
# compresses inline is resent in full on every UPDATE, so this phase would pass
# without the unchanged-TOAST path ever running. Postgres' own test_decoding is
# the authority on what the walsender emits — not our expectation of it.
src_psql -c "SELECT pg_create_logical_replication_slot('toast_probe','test_decoding');" >/dev/null
src_psql -c "UPDATE public.users SET score = score WHERE id = 1;" >/dev/null
probe=$(src_psql -tAc "SELECT string_agg(data, ' ') FROM pg_logical_slot_get_changes('toast_probe',NULL,NULL)")
src_psql -c "SELECT pg_drop_replication_slot('toast_probe');" >/dev/null
case "${probe}" in
  *unchanged-toast-datum*) echo "   fixture confirmed: walsender reports unchanged-toast-datum" ;;
  *) echo "bio is not stored out of line: the walsender resends it in full, so this"
     echo "phase would not exercise the unchanged-TOAST path at all. Fix the fixture."
     exit 1 ;;
esac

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

say "3) unchanged-TOAST behind a dedup window: rewrite bio, then touch another column"
# Both UPDATEs land in one apply group, so the per-PK dedup collapses them. The
# survivor carries bio as unchanged-TOAST, and the value the first UPDATE wrote
# exists only in the row that was dropped — so a dedup that discards rows
# without merging cell state resolves bio to its pre-batch value and silently
# loses the rewrite. The mask is doing what it is told; the wrong row is being
# handed to it.
src_psql <<'SQL'
UPDATE public.users SET bio = public.big_text(id * 7) WHERE id <= 100;
UPDATE public.users SET score = score + 7, updated_at = now() WHERE id <= 100;
SQL
out=$(replicate)
echo "   ${out}"
rows_in=$(printf '%s' "${out}" | sed -n 's/.*rows_in=\([0-9]*\).*/\1/p')
rows_applied=$(printf '%s' "${out}" | sed -n 's/.*rows_applied=\([0-9]*\).*/\1/p')
# A test that cannot fail is worse than no test: if the two UPDATEs did not
# share an apply group then nothing was deduped and this phase proves nothing.
if [ -z "${rows_in}" ] || [ -z "${rows_applied}" ] || [ "${rows_applied}" -ge "${rows_in}" ]; then
  echo "dedup collapsed nothing (rows_in=${rows_in:-?} rows_applied=${rows_applied:-?}):"
  echo "the two UPDATEs did not share an apply group, so this phase is vacuous"
  exit 1
fi
echo "   dedup collapsed ${rows_in} rows into ${rows_applied}"
compare "toast rewrite behind a dedup window"

say "4) crash recovery: ${RESTARTS} SIGKILLs mid-stream, then catch up"
src_psql <<'SQL'
INSERT INTO public.users
SELECT g, 'late'||g||'@x.io', g, public.big_text(g), now()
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

say "5) replay safety: run again with nothing new — must be a no-op"
out=$(replicate)
echo "   ${out}"
compare "redundant run"

say "6) post-crash workload continues cleanly"
src_psql <<'SQL'
BEGIN;
INSERT INTO public.orders SELECT g, 1, g::numeric(12,2), 'after crash' FROM generate_series(5000, 5200) g;
UPDATE public.orders SET total = total + 1 WHERE id > 5100;
COMMIT;
SQL
replicate
compare "post-crash workload"

say "7) the progress row's two position representations agree"
# The typed pg_lsn column is what this sink reads; the kind-tagged text column is
# what a source whose position is not a pg_lsn will use. They are written
# together, so a divergence means one of the write paths was missed.
agree=$(dst_psql -tAc "SELECT count(*) FROM lightbytes.apply_progress
                        WHERE last_applied_position IS DISTINCT FROM last_applied_commit_lsn::text
                           OR position_kind <> 1")
if [ "${agree}" != "0" ]; then
  echo "progress row disagrees with itself on ${agree} row(s):"
  dst_psql -c "SELECT pipeline_id, last_applied_commit_lsn, position_kind, last_applied_position
                 FROM lightbytes.apply_progress"
  exit 1
fi
rows=$(dst_psql -tAc "SELECT count(*) FROM lightbytes.apply_progress")
# Guard against passing because there is nothing to compare.
if [ "${rows}" = "0" ]; then
  echo "no progress rows at all — this phase would pass vacuously"
  exit 1
fi
echo "   ${rows} progress row(s), both representations agree"

say "CDC rig passed for postgres:${PG_VERSION} (${RESTARTS} hard restarts, zero loss, zero dupes)"
