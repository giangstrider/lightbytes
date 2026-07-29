#!/usr/bin/env bash
# Postgres -> ClickHouse rig.
#
# Verifies twice, on purpose: once through `FINAL` with unmerged parts present, and
# again after `OPTIMIZE TABLE ... FINAL`. ReplacingMergeTree replaces whole rows, so
# an unchanged-TOAST placeholder that reached the table would still read correctly
# through FINAL and only destroy the real value when a background merge ran. A rig
# that checked once, before merging, would pass while the data was already doomed.
#
# Usage: PG_VERSION=17 tests/integration/run_clickhouse_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_clickhouse_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
CH_VERSION=${CH_VERSION:-24.8}
SRC="lb-ch-src-$$"
CH="lb-ch-server-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15501}
CH_PORT=${CH_PORT:-15502}
RESTARTS=${RESTARTS:-4}
WORKDIR=$(mktemp -d)

cleanup() {
  # -v removes each container's anonymous data volume too. Without it every rig run
  # leaves a Postgres or MySQL data directory behind: 416 of them, 34.5 GB, was enough
  # to make every subsequent rig fail with "postgres never became ready" — which reads
  # as a broken pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${CH}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }
# The image disables network access for `default` unless credentials are given, so
# these are set — which also means the sink's auth headers are exercised rather
# than skipped.
CH_USER=lb
CH_PASS=lbsecret
# Query over HTTP from the host, so no bind mount is needed.
ch() { curl -sS --fail-with-body -H "X-ClickHouse-User: ${CH_USER}" \
            -H "X-ClickHouse-Key: ${CH_PASS}" \
            "http://127.0.0.1:${CH_PORT}/" --data-binary @-; }
chq() { printf '%s' "$1" | ch; }

say "starting postgres:${PG_VERSION} and clickhouse-server:${CH_VERSION}"
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
docker run -d --name "${CH}" -p "${CH_PORT}:8123" \
  -e CLICKHOUSE_USER="${CH_USER}" -e CLICKHOUSE_PASSWORD="${CH_PASS}" \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  --ulimit nofile=262144:262144 "clickhouse/clickhouse-server:${CH_VERSION}" >/dev/null

for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${SRC}" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"
  sleep 1
done
for i in $(seq 1 90); do
  chq "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "clickhouse never became ready"
  sleep 1
done
# `is_deleted` on ReplacingMergeTree needs 23.2+; say so here rather than failing
# later with a parser error nobody will connect to the version.
ver=$(chq "SELECT version()" | tr -d '\n')
echo "   clickhouse ${ver}"
case "${ver}" in
  1[0-9].*|2[0-2].*) fail "clickhouse ${ver} is too old: ReplacingMergeTree needs 23.2+ for is_deleted" ;;
esac

say "provisioning source schema"
src_psql <<'SQL' >/dev/null
-- Incompressible, so the value really is stored out of line: a repetitive string
-- of the same length compresses inline and is resent in full on every UPDATE,
-- which would make the unchanged-TOAST phases below vacuous.
CREATE FUNCTION public.big_text(seed bigint) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT string_agg(md5(seed::text || g::text), '') FROM generate_series(1, 200) g $$;

CREATE TABLE public.users (
  id     bigint PRIMARY KEY,
  email  text,
  score  int,
  bio    text
);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.users;
SELECT pg_create_logical_replication_slot('lightbytes_cdc','pgoutput');
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_cdc"

[sink.clickhouse]
url      = "http://127.0.0.1:${CH_PORT}"
database = "cdc"
user     = "${CH_USER}"
password = "${CH_PASS}"

[tables]
include = ["public.*"]
TOML

replicate() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up "$@"; }

# Both sides render each row to the same text and sort the lines identically, so
# the digests are comparable without relying on either engine's row order.
#
# `COLLATE "C"` is load-bearing: Postgres sorts with the database collation, where
# punctuation and case are weighted, while ClickHouse's arraySort compares bytes.
# Without it the two sides agree on every row and still produce different digests,
# which reads exactly like a data bug.
source_digest() {
  src_psql -tAc "
    SELECT count(*) || ':' || md5(coalesce(string_agg(line, E'\n' ORDER BY line COLLATE \"C\"), ''))
    FROM (SELECT coalesce(id::text,'~') || '|' || coalesce(email,'~') || '|' ||
                 coalesce(score::text,'~') || '|' || coalesce(bio,'~') AS line
          FROM public.users) s"
}

target_digest() {
  chq "
    SELECT concat(toString(count()), ':',
                  lower(hex(MD5(arrayStringConcat(arraySort(groupArray(line)), '\n')))))
    FROM (SELECT concat(ifNull(id,'~'),'|',ifNull(email,'~'),'|',
                        ifNull(score,'~'),'|',ifNull(bio,'~')) AS line
          FROM cdc.public_users FINAL
          WHERE _lb_is_deleted = 0)" | tr -d '\n'
}

compare() {
  local label=$1 s d
  s=$(source_digest)
  d=$(target_digest)
  if [ "$s" != "$d" ]; then
    echo "MISMATCH after ${label}:"
    echo "  source:      $s"
    echo "  clickhouse:  $d"
    chq "SELECT id, email, score, substring(ifNull(bio,''), 1, 24) FROM cdc.public_users FINAL ORDER BY id LIMIT 10 FORMAT TabSeparated" || true
    exit 1
  fi
  echo "   ${label}: ${s} (identical)"
}

# The merge is what turns a bad row into lost data, so force it and re-check.
compare_merged() {
  local label=$1
  chq "OPTIMIZE TABLE cdc.public_users FINAL" >/dev/null
  compare "${label} (after OPTIMIZE FINAL)"
}

say "1) inserts, updates, deletes and NULLs"
src_psql <<'SQL' >/dev/null
INSERT INTO public.users SELECT g, 'user'||g||'@x.io', g % 100, public.big_text(g)
  FROM generate_series(1, 300) g;
BEGIN;
UPDATE public.users SET score = score + 1000 WHERE id % 5 = 0;
UPDATE public.users SET email = NULL WHERE id % 11 = 0;
DELETE FROM public.users WHERE id % 13 = 0;
COMMIT;
SQL
replicate --verbose >/dev/null
compare "initial workload"
compare_merged "initial workload"

say "2) unchanged-TOAST: update another column and let the merge run"
# THE trap. The update carries bio as a placeholder; if that placeholder is
# inserted, it wins the version comparison and OPTIMIZE FINAL discards the row that
# held the real value. Reading before the merge would not show it.
src_psql -c "UPDATE public.users SET score = score + 7 WHERE id <= 100;" >/dev/null
replicate >/dev/null
compare "toast-preserving update"
compare_merged "toast-preserving update"
short=$(chq "SELECT count() FROM cdc.public_users FINAL WHERE _lb_is_deleted = 0 AND (bio IS NULL OR length(bio) < 6400)" | tr -d '\n')
[ "${short}" = "0" ] || fail "${short} row(s) lost their TOASTed bio through the merge"
echo "   every surviving row still holds a full 6400-char bio"

say "3) a rewrite followed by a touch, inside one apply group"
# Two updates to the same keys land in one apply group: the survivor carries the
# placeholder and the rewritten value exists only in the row that was collapsed
# away, so the collapse has to back-fill it.
src_psql <<'SQL' >/dev/null
UPDATE public.users SET bio = public.big_text(id * 7) WHERE id <= 60;
UPDATE public.users SET score = score + 1 WHERE id <= 60;
SQL
out=$(replicate)
echo "   ${out}"
rows_in=$(printf '%s' "${out}" | sed -n 's/.*rows_in=\([0-9]*\).*/\1/p')
rows_applied=$(printf '%s' "${out}" | sed -n 's/.*rows_applied=\([0-9]*\).*/\1/p')
# If the two updates did not share an apply group there was no collapse, and this
# phase proves nothing.
[ -n "${rows_applied}" ] && [ "${rows_applied}" -lt "${rows_in}" ] \
  || fail "the collapse did nothing (rows_in=${rows_in:-?} rows_applied=${rows_applied:-?}): the two updates did not share an apply group"
echo "   collapsed ${rows_in} rows into ${rows_applied}"
compare "rewrite behind a collapse"
compare_merged "rewrite behind a collapse"

say "4) deletes are gone, not merely flagged"
# `id` is a String in this version of the sink — every column is — so arithmetic
# needs an explicit cast. Worth remembering when writing a consumer.
gone=$(chq "SELECT count() FROM cdc.public_users FINAL WHERE _lb_is_deleted = 0 AND toInt64(id) % 13 = 0" | tr -d '\n')
[ "${gone}" = "0" ] || fail "${gone} deleted row(s) are still visible"
echo "   no deleted row survives FINAL"

say "5) ${RESTARTS} SIGKILLs mid-stream, then catch up"
src_psql <<'SQL' >/dev/null
INSERT INTO public.users SELECT g, 'late'||g||'@x.io', g, public.big_text(g)
  FROM generate_series(1001, 2500) g;
UPDATE public.users SET score = score * 2 WHERE id BETWEEN 1001 AND 1800;
DELETE FROM public.users WHERE id BETWEEN 2200 AND 2300;
SQL
for i in $(seq 1 "${RESTARTS}"); do
  "${BIN}" run --config "${WORKDIR}/pipe.toml" &
  pid=$!
  sleep "$(awk -v i="$i" 'BEGIN{print 0.4 + (i % 3) * 0.4}')"
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  echo "   restart ${i}: killed mid-stream"
done
replicate >/dev/null
compare "${RESTARTS} hard kills"
compare_merged "${RESTARTS} hard kills"

say "6) replay safety: a redundant run must converge, not duplicate"
replicate >/dev/null
compare "redundant run"
compare_merged "redundant run"

say "ClickHouse rig passed for postgres:${PG_VERSION} -> clickhouse:${CH_VERSION}"
