#!/usr/bin/env bash
# Per-table resync rig (v0.4).
#
# `resync --table` exists for the cases replication cannot fix by itself: an
# incompatible type change, a destination someone edited, a table that fell
# behind. It rebuilds that one table from the source and swaps it in — with the
# pipeline still running, which is the part worth testing.
#
# The rig deliberately damages ONE table on the destination in a range nothing
# writes to again, so ongoing replication cannot quietly repair it, and asserts
# the damage is visible first. Then it resyncs while the pipeline is live and
# writes are flowing to both tables, and demands:
#   1. the resynced table matches the source
#   2. the OTHER published table was never disturbed — a resync is one table
#   3. the same still-running pipeline keeps replicating into the swapped table
#   4. the table that was replaced is kept, not destroyed (invariant 6)
#   5. a restart after the swap is clean
#
# Usage: PG_VERSION=17 tests/integration/run_resync_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_resync_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-rs-src-$$"
DST="lb-rs-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15391}
DST_PORT=${DST_PORT:-15392}
WORKDIR=$(mktemp -d)
PIPE_PID=""

cleanup() {
  [ -n "${PIPE_PID}" ] && kill -9 "${PIPE_PID}" 2>/dev/null || true
  # -v removes each container's anonymous data volume too. Without it every rig run
  # leaves a Postgres or MySQL data directory behind: 416 of them, 34.5 GB, was enough
  # to make every subsequent rig fail with "postgres never became ready" — which reads
  # as a broken pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; [ -f "${WORKDIR}/run.log" ] && tail -30 "${WORKDIR}/run.log"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }

say "starting source + target postgres:${PG_VERSION}"
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null
for c in "${SRC}" "${DST}"; do
  for i in $(seq 1 60); do
    # Over TCP, never the unix socket: the entrypoint runs its initdb server with
    # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
    # on the port the pipeline actually connects to.
    docker exec "$c" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
    [ "$i" = 60 ] && fail "postgres $c never became ready"
    sleep 1
  done
done

say "provisioning two published tables"
src_psql <<'SQL'
CREATE TABLE public.orders (id bigint PRIMARY KEY, total numeric(12,2), note text);
CREATE TABLE public.other  (id bigint PRIMARY KEY, v text);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.orders, public.other;
SELECT pg_create_logical_replication_slot('lightbytes_rs','pgoutput');
-- Big enough that the copy takes long enough for the writer below to get ahead
-- of it, so the catch-up has real work rather than walking into a quiet source.
INSERT INTO public.orders SELECT g, g * 1.5, repeat('note-',40)||g FROM generate_series(1,40000) g;
INSERT INTO public.other  SELECT g, 'other-'||g FROM generate_series(1,500) g;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_rs"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"
[tables]
include = ["public.*"]
[heartbeat]
interval = "2s"
TOML

catch_up() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null; }

hash_of() {  # $1 = psql fn, $2 = table
  $1 -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.$2 x"
}
compare() {  # $1 = label, $2 = table, $3 = seconds to allow for convergence
  local label=$1 t=$2 budget=${3:-0} s d waited=0
  while : ; do
    s=$(hash_of src_psql "$t"); d=$(hash_of dst_psql "$t")
    [ "$s" = "$d" ] && break
    if [ "${waited}" -ge "${budget}" ]; then
      fail "${t} diverged after ${label}: source=${s} target=${d}"
    fi
    waited=$((waited + 1)); sleep 1
  done
  echo "   ${t} after ${label}: ${s} (identical)"
}

say "1) baseline replication of both tables"
catch_up
compare baseline orders
compare baseline other

say "2) damage public.orders on the DESTINATION, in a range nothing writes again"
dst_psql <<'SQL'
UPDATE public.orders SET total = -1, note = 'corrupted' WHERE id BETWEEN 1 AND 400;
DELETE FROM public.orders WHERE id BETWEEN 500 AND 900;
SQL
s=$(hash_of src_psql orders); d=$(hash_of dst_psql orders)
[ "$s" != "$d" ] || fail "the damage did not take — this rig would prove nothing"
echo "   orders now differs: source=${s} target=${d}"
compare "damage (other untouched)" other

say "3) resync while the pipeline is live and writes are flowing"
"${BIN}" run --config "${WORKDIR}/pipe.toml" --verbose > "${WORKDIR}/run.log" 2>&1 &
PIPE_PID=$!
sleep 2
kill -0 "${PIPE_PID}" 2>/dev/null || fail "pipeline died before the resync started"

# Keep both tables moving underneath the resync, so the catch-up has real work
# and the swap has to win a race rather than walk into a quiet destination.
(
  for i in $(seq 1 25); do
    src_psql -c "INSERT INTO public.orders VALUES (${i}0000, ${i}.25, 'live-${i}');
                 UPDATE public.orders SET note = 'moved-${i}' WHERE id = 700 + ${i};
                 INSERT INTO public.other VALUES (${i}0000, 'live-${i}');" >/dev/null 2>&1 || true
    sleep 0.4
  done
) &
WRITER_PID=$!

out=$("${BIN}" resync --config "${WORKDIR}/pipe.toml" --table public.orders --verbose 2>&1) || {
  echo "${out}"; fail "resync exited non-zero"
}
echo "${out}" | sed 's/^/   | /'
wait "${WRITER_PID}" 2>/dev/null || true

kill -0 "${PIPE_PID}" 2>/dev/null || fail "the pipeline did not survive the resync"

say "4) the resynced table matches the source, and the other one was untouched"
compare resync orders 60
compare resync other 60

say "5) the replaced table is kept, not destroyed"
replaced=$(echo "${out}" | awk '/kept as/ {print $NF}')
[ -n "${replaced}" ] || fail "resync did not report where it kept the replaced table"
kept=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                      WHERE n.nspname='lightbytes' AND c.relname='${replaced#lightbytes.}'")
[ "${kept}" = "1" ] || fail "replaced table ${replaced} is gone — invariant 6 says we keep it"
echo "   kept ${replaced}"

# RENAME TO leaves indexes alone and SET SCHEMA drags them along, so a naive swap
# leaves the shadow's rs_<oid>_pkey on the operator's table and walks
# orders_pkey into the lightbytes schema, where the next resync collides with it.
pk=$(dst_psql -tAc "SELECT c.conname FROM pg_constraint c
                    JOIN pg_class t ON t.oid = c.conrelid
                    JOIN pg_namespace n ON n.oid = t.relnamespace
                    WHERE n.nspname='public' AND t.relname='orders' AND c.contype='p'")
[ "${pk}" = "orders_pkey" ] || fail "swapped-in table's primary key is named '${pk}', not orders_pkey"
# ^rs_<digits>_pkey$ is the shadow's own index name; rs_old_* indexes legitimately
# remain on the table we kept.
stale=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                       WHERE c.relname ~ '^rs_[0-9]+_pkey\$' AND n.nspname IN ('public','lightbytes')")
[ "${stale}" = "0" ] || fail "${stale} shadow index name(s) survived the swap"
echo "   primary key kept its name: ${pk}"

say "6) the same running pipeline keeps replicating into the swapped-in table"
src_psql <<'SQL'
INSERT INTO public.orders SELECT g, g * 2.5, 'after-swap-'||g FROM generate_series(900000,900200) g;
UPDATE public.orders SET total = total + 1 WHERE id BETWEEN 1 AND 100;
DELETE FROM public.orders WHERE id BETWEEN 30000 AND 30100;
INSERT INTO public.other SELECT g, 'after-swap-'||g FROM generate_series(900000,900100) g;
SQL
compare "post-swap workload" orders 60
compare "post-swap workload" other 60

say "7) restart after the swap is clean"
kill -9 "${PIPE_PID}" 2>/dev/null || true
wait "${PIPE_PID}" 2>/dev/null || true
PIPE_PID=""
src_psql -c "UPDATE public.orders SET note = 'post-restart' WHERE id % 97 = 0;" >/dev/null
catch_up
compare "restart after swap" orders
compare "restart after swap" other

say "8) --drop-replaced really drops it"
out2=$("${BIN}" resync --config "${WORKDIR}/pipe.toml" --table public.orders --drop-replaced 2>&1) || {
  echo "${out2}"; fail "second resync exited non-zero"
}
echo "${out2}" | sed 's/^/   | /'
echo "${out2}" | grep -q "kept as" && fail "--drop-replaced still kept the old table"
# relkind='r': pg_class holds the kept table's index under the same prefix.
leftovers=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                           WHERE n.nspname='lightbytes' AND c.relname LIKE 'rs_old_%' AND c.relkind='r'")
[ "${leftovers}" = "1" ] || fail "expected exactly the first resync's kept table, found ${leftovers}"
compare "second resync" orders
compare "second resync" other

say "9) the resync slot did not leak"
slots=$(src_psql -tAc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'lightbytes_rs_rs'")
[ "${slots}" = "0" ] || fail "resync slot left behind — it would pin WAL forever"
echo "   no resync slot remains"

say "10) refusals are clear"
rc=0; "${BIN}" resync --config "${WORKDIR}/pipe.toml" --table nodots >/dev/null 2>&1 || rc=$?
[ "${rc}" = "10" ] || fail "unqualified --table should exit 10 (config), got ${rc}"
src_psql -c "CREATE TABLE public.unpublished (id bigint PRIMARY KEY);" >/dev/null
rc=0; "${BIN}" resync --config "${WORKDIR}/pipe.toml" --table public.unpublished >/dev/null 2>&1 || rc=$?
[ "${rc}" = "10" ] || fail "resync of an unpublished table should exit 10 (config), got ${rc}"
echo "   both refused with exit 10"

say "resync rig passed for postgres:${PG_VERSION}"
