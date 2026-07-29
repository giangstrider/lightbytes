#!/usr/bin/env bash
# MySQL `resync --table`: rebuild one table's destination copy and swap it in, live.
#
# The MySQL half of run_resync_rig.sh, and it must prove the same thing that rig proves:
# the swap is only safe while the shadow is at least as current as the live pipeline,
# because changes the live pipeline has already applied to the old table are never
# re-delivered. Swapping in an older shadow loses them silently and permanently.
#
# What differs from the Postgres rig, and why each difference is tested:
#
#  * **Nothing pins the binlog.** A Postgres resync slot holds the WAL the catch-up rounds
#    need; MySQL has no per-consumer retention at all, so the rounds race the server's own
#    purge schedule. That is a documented limitation, not a bug, but the resume check has to
#    fail loudly rather than swap in a table with a hole.
#  * **The concurrent-resync guard is a destination advisory lock**, because there is no
#    `DROP_REPLICATION_SLOT fails while in use` to borrow. A second resync must be refused.
#  * **The shadow is named from a digest**, not a relation OID, since MySQL has no OIDs.
#
# Usage: tests/integration/run_mysql_resync_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_mysql_resync_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-myr-src-$$"
DST="lb-myr-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15381}
DST_PORT=${DST_PORT:-15382}
ROWS=${ROWS:-20000}
WORKDIR=$(mktemp -d)

cleanup() {
  # -v so the container's anonymous data volume goes too; without it every run leaves a
  # MySQL data directory behind and the suite eventually dies of a full disk.
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  [ -n "${PIPE_PID:-}" ] && kill -9 "${PIPE_PID}" 2>/dev/null || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; exit 1; }
drop_pw_warning() { grep -v '^mysql: \[Warning\] Using a password' >&2 || true; }
my() {
  docker exec -i "${SRC}" mysql -ulb -plbpass -D app --batch --raw "$@" 2> >(drop_pw_warning)
}
my_root() {
  docker exec -i "${SRC}" mysql -uroot -plbroot --batch --raw "$@" 2> >(drop_pw_warning)
}
dst_psql() { docker exec -i "${DST}" psql -U lb -d target -v ON_ERROR_STOP=1 "$@"; }

say "starting mysql:${MYSQL_VERSION} + postgres:${PG_VERSION}"
docker run -d --name "${SRC}" \
  -e MYSQL_ROOT_PASSWORD=lbroot -e MYSQL_DATABASE=app \
  -e MYSQL_USER=lb -e MYSQL_PASSWORD=lbpass \
  -p "${SRC_PORT}:3306" "mysql:${MYSQL_VERSION}" \
  --server-id=1 --log-bin=binlog --binlog-format=ROW --binlog-row-image=FULL \
  --binlog-row-metadata=FULL --gtid-mode=ON --enforce-gtid-consistency=ON >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=target \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null

for i in $(seq 1 90); do
  # Over TCP, never the unix socket: the entrypoint initialises the database behind a
  # temporary server started with `--skip-networking`, so a socket probe can be answered
  # by a server that is about to be shut down and replaced.
  docker exec "${SRC}" mysql -h 127.0.0.1 --protocol=TCP -ulb -plbpass -N -B -D app \
    -e "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "mysql never became ready"
  sleep 2
done
for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${DST}" psql -h 127.0.0.1 -U lb -d target -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"
  sleep 1
done
my_root -e "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'lb'@'%';
            FLUSH PRIVILEGES;"

say "provisioning two selected tables"
my <<'SQL'
CREATE TABLE orders (id BIGINT PRIMARY KEY, total DECIMAL(12,2), note VARCHAR(200),
                     placed DATETIME(3)) ENGINE=InnoDB;
CREATE TABLE other  (id BIGINT PRIMARY KEY, label VARCHAR(100)) ENGINE=InnoDB;
SQL
my -e "SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO orders
SELECT n, n * 2.5, CONCAT('note-', n), '2026-07-28 01:02:03.456'
FROM (WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < ${ROWS})
      SELECT n FROM s) x;
INSERT INTO other
SELECT n, CONCAT('label-', n)
FROM (WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 500)
      SELECT n FROM s) x;"

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "mysql_resync_rig"

[source]
kind = "mysql"

[source.mysql]
host = "127.0.0.1"
port = ${SRC_PORT}
user = "lb"
password = "lbpass"
database = "app"
server_id = 4245
tls = "preferred"

[sink]
kind = "postgres"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[tables]
include = ["app.orders", "app.other"]
TOML

compare() {
  local label=$1 t=$2 s d
  case "$t" in
    orders)
      s=$(my -N -e "SET SESSION group_concat_max_len = 4294967295, time_zone = '+00:00';
            SELECT CONCAT(COUNT(*),':',IFNULL(MD5(GROUP_CONCAT(r ORDER BY r SEPARATOR ',')),'-'))
              FROM (SELECT MD5(CONCAT_WS(0x1f, id, IFNULL(total,0x1e), IFNULL(note,0x1e),
                    IFNULL(DATE_FORMAT(placed,'%Y-%m-%d %H:%i:%s.%f'),0x1e))) AS r
                    FROM orders) x")
      d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(r, ',' ORDER BY r COLLATE \"C\")),'-')
              FROM (SELECT md5(concat_ws(chr(31), id, coalesce(total::text,chr(30)),
                    coalesce(note,chr(30)),
                    coalesce(to_char(placed,'YYYY-MM-DD HH24:MI:SS.US'),chr(30)))) AS r
                    FROM app.orders) x") ;;
    other)
      s=$(my -N -e "SET SESSION group_concat_max_len = 4294967295;
            SELECT CONCAT(COUNT(*),':',IFNULL(MD5(GROUP_CONCAT(CONCAT_WS(0x1f,id,IFNULL(label,0x1e))
              ORDER BY id SEPARATOR ',')),'-')) FROM other")
      d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(concat_ws(chr(31),id,
              coalesce(label,chr(30))), ',' ORDER BY id)),'-') FROM app.other") ;;
  esac
  [ "$s" = "$d" ] || fail "MISMATCH in ${t} after ${label}: source ${s} vs target ${d}"
  echo "   ${t}: ${s} (identical)"
}

say "1) initial load and baseline replication of both tables"
"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" --workers 4 --rows-per-partition 4000 \
  >"${WORKDIR}/snap.log" 2>&1 || { cat "${WORKDIR}/snap.log"; fail "snapshot failed"; }
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null 2>&1
compare "baseline" orders
compare "baseline" other

say "2) damage app.orders on the DESTINATION, in a range nothing writes again"
# The damage has to be invisible to normal CDC — a range no later write touches — or the
# pipeline would repair it on its own and the rig would pass without resync doing anything.
dst_psql -c "UPDATE app.orders SET total = -1, note = 'CORRUPT'
             WHERE id BETWEEN 5000 AND 6000" >/dev/null
bad=$(dst_psql -tAc "SELECT count(*) FROM app.orders WHERE note = 'CORRUPT'")
[ "${bad}" = "1001" ] || fail "expected 1001 damaged rows, found ${bad}"
echo "   ${bad} rows damaged, and CDC will not repair them on its own"

say "3) resync while the pipeline is live and writes are flowing"
"${BIN}" run --config "${WORKDIR}/pipe.toml" >"${WORKDIR}/pipe.log" 2>&1 &
PIPE_PID=$!
sleep 2
kill -0 "${PIPE_PID}" 2>/dev/null || { cat "${WORKDIR}/pipe.log"; fail "pipeline died at startup"; }
(
  for i in $(seq 1 40); do
    # Alternate between "both tables" and "the UNRESYNCED table only".
    #
    # The second shape is the one that matters and it used to happen only by
    # luck. A resync's sink drops every relation but one, so a transaction
    # touching only `other` produces an apply group with nothing in it for the
    # sink — the path that records a position with no data beside it. That path
    # recorded a bare Postgres LSN regardless of source, so against a MySQL
    # watermark it was refused and the catch-up died. Writing to both tables in
    # one statement, as this loop used to, almost always left something of ours
    # in the group and hid it; CI found it on a slower runner.
    if [ $(( i % 2 )) -eq 0 ]; then
      docker exec -i "${SRC}" mysql -ulb -plbpass -D app -e "
        INSERT INTO other VALUES (10000 + ${i}, 'live-${i}');" >/dev/null 2>&1 || true
    else
      docker exec -i "${SRC}" mysql -ulb -plbpass -D app -e "
        INSERT INTO orders VALUES (${ROWS} + ${i}, ${i}, 'live-${i}', NOW(3));
        UPDATE orders SET total = total + 1 WHERE id = $(( 100 + i ));" >/dev/null 2>&1 || true
    fi
    sleep 0.2
  done
) &
writer=$!
# A second writer that touches ONLY the unresynced table, with no pause, for the
# whole resync. Between the shadow's consistent point and the end of catch-up
# there must be at least one transaction the resync sink drops entirely — that is
# the apply group with no data of ours in it, and it is the only way to reach the
# "record a position with nothing beside it" path. Left to chance it fires on a
# slow CI runner and not on a developer's laptop, which is how it shipped.
(
  for j in $(seq 1 400); do
    docker exec -i "${SRC}" mysql -ulb -plbpass -D app -e "
      INSERT INTO other VALUES (900000 + ${j}, 'other-only-${j}');" >/dev/null 2>&1 || true
  done
) &
other_writer=$!

out=$("${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.orders --workers 4 \
        --rows-per-partition 4000 --verbose 2>&1) || {
  kill "${other_writer}" 2>/dev/null || true
  echo "${out}"; fail "resync exited non-zero"; }
kill "${other_writer}" 2>/dev/null || true
wait "${other_writer}" 2>/dev/null || true
echo "${out}" | sed 's/^/   | /'
wait "${writer}" 2>/dev/null || true

# It must actually have swapped, and under the lock rather than by luck.
echo "${out}" | grep -q "FLUSH TABLES WITH READ LOCK" \
  || fail "resync did not report taking the consistency lock"
echo "${out}" | grep -q "swapped_at" || fail "resync did not report a swap"

say "4) the resynced table matches the source, and the other one was untouched"
# NOT a second `run --until-caught-up`: the live pipeline is still streaming, and two dump
# connections sharing one server_id make MySQL evict one of them (error 1236). Wait for the
# pipeline that is already running instead — which is also what an operator would do.
wait_caught_up() {
  local want first
  want=$(my -N -e "SELECT COUNT(*) FROM orders")
  for _ in $(seq 1 60); do
    first=$(dst_psql -tAc "SELECT count(*) FROM app.orders")
    [ "${first}" = "${want}" ] && return 0
    sleep 1
  done
  fail "the live pipeline never caught up: source has ${want} rows, destination ${first}"
}
wait_caught_up
compare "resync" orders
compare "resync" other
gone=$(dst_psql -tAc "SELECT count(*) FROM app.orders WHERE note = 'CORRUPT'")
[ "${gone}" = "0" ] || fail "${gone} damaged rows survived the resync"
echo "   all damage repaired"

say "5) the replaced table is kept, not destroyed"
replaced=$(echo "${out}" | awk '/kept as/ {print $NF}')
[ -n "${replaced}" ] || fail "resync did not report where it kept the replaced table"
kept=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                      WHERE n.nspname='lightbytes' AND c.relname='${replaced#lightbytes.}'")
[ "${kept}" = "1" ] || fail "replaced table ${replaced} is gone — invariant 6 says we keep it"
echo "   kept ${replaced}"

say "6) the swapped-in table kept its own primary key name"
# RENAME TO leaves indexes alone and SET SCHEMA drags them along, so a naive swap leaves the
# shadow's rs_<id>_pkey on the operator's table and walks orders_pkey into the lightbytes
# schema, where the next resync collides with it. This failed exactly once, on the Postgres
# side, which is why it is asserted on both.
pk=$(dst_psql -tAc "SELECT c.conname FROM pg_constraint c
                    JOIN pg_class t ON t.oid = c.conrelid
                    JOIN pg_namespace n ON n.oid = t.relnamespace
                    WHERE n.nspname='app' AND t.relname='orders' AND c.contype='p'")
[ "${pk}" = "orders_pkey" ] || fail "swapped-in table's primary key is named '${pk}'"
# The shadow's own name is rs_<16 hex>; rs_old_* indexes legitimately remain on the kept copy.
stale=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                       WHERE c.relname ~ '^rs_[0-9a-f]{16}_pkey\$' AND n.nspname IN ('app','lightbytes')")
[ "${stale}" = "0" ] || fail "${stale} shadow index name(s) survived the swap"
echo "   primary key kept its name: ${pk}"

say "7) the same running pipeline keeps replicating into the swapped-in table"
kill -0 "${PIPE_PID}" 2>/dev/null || { cat "${WORKDIR}/pipe.log"; fail "the live pipeline died during the resync"; }
my -e "INSERT INTO orders VALUES (900001, 1.5, 'after-swap', '2026-08-01 00:00:00.000'),
                                 (900002, 2.5, 'after-swap', '2026-08-01 00:00:00.000');
       UPDATE orders SET total = total + 1 WHERE id BETWEEN 1 AND 50;"
for i in $(seq 1 40); do
  n=$(dst_psql -tAc "SELECT count(*) FROM app.orders WHERE note = 'after-swap'")
  [ "${n}" = "2" ] && break
  sleep 1
done
[ "${n:-0}" = "2" ] || fail "the still-running pipeline did not write into the swapped-in table"
kill -9 "${PIPE_PID}" 2>/dev/null || true
wait "${PIPE_PID}" 2>/dev/null || true
PIPE_PID=
# A hard-killed predecessor can still hold its dump connection for a moment, so this run
# doubles as the retry check.
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null 2>&1 || true
compare "post-swap writes" orders

say "8) a second resync of the same table is refused while one holds the guard"
# Postgres gets this free from DROP_REPLICATION_SLOT failing on a slot in use. MySQL has no
# slot, so a destination advisory lock stands in — and an untested guard is not a guard.
# The lock is session-scoped, so the holder has to be a session that STAYS OPEN — taking it
# from a psql that exits immediately releases it again and the phase would prove nothing.
docker exec -d "${DST}" psql -U lb -d target -c \
  "SELECT pg_advisory_lock(hashtext('mysql_resync_rig:resync:app.orders')), pg_sleep(120)" >/dev/null
held=no
for _ in $(seq 1 20); do
  n=$(dst_psql -tAc "SELECT count(*) FROM pg_locks
                     WHERE locktype='advisory' AND granted
                       AND objid = (hashtext('mysql_resync_rig:resync:app.orders')::bigint & 4294967295)")
  [ "${n}" != "0" ] && { held=yes; break; }
  sleep 1
done
[ "${held}" = "yes" ] || fail "the simulated concurrent resync never took the lock, so this phase would be vacuous"
rc=0
"${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.orders >"${WORKDIR}/second.log" 2>&1 || rc=$?
if [ "${rc}" = "0" ]; then
  cat "${WORKDIR}/second.log"
  fail "a second concurrent resync succeeded — two resyncs of one table can swap over each other"
fi
grep -qi "already running" "${WORKDIR}/second.log" \
  || { cat "${WORKDIR}/second.log"; fail "the refusal did not say another resync was running"; }
echo "   refused with exit ${rc}"
# Release the guard before the next phase, and *verify* it: pkill inside the container does
# not reach the backend, and a lock still held would make the next resync fail for the wrong
# reason — which is how this rig first reported a --no-lock bug that did not exist.
dst_psql -c "SELECT pg_terminate_backend(pid) FROM pg_locks l
             JOIN pg_stat_activity a USING (pid)
             WHERE l.locktype='advisory' AND l.granted
               AND a.pid <> pg_backend_pid()" >/dev/null
for _ in $(seq 1 20); do
  n=$(dst_psql -tAc "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted")
  [ "${n}" = "0" ] && break
  sleep 1
done
[ "${n}" = "0" ] || fail "the simulated resync's advisory lock was never released"

say "9) refusals are clear"
rc=0; "${BIN}" resync --config "${WORKDIR}/pipe.toml" --table nodots >/dev/null 2>&1 || rc=$?
[ "${rc}" = "10" ] || fail "unqualified --table should exit 10 (config), got ${rc}"
my -e "CREATE TABLE unselected (id BIGINT PRIMARY KEY);"
rc=0; "${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.unselected >/dev/null 2>&1 || rc=$?
[ "${rc}" = "10" ] || fail "resync of an unselected table should exit 10 (config), got ${rc}"
my -e "CREATE TABLE nokey (id BIGINT, v INT);"
rc=0; "${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.nokey >/dev/null 2>&1 || rc=$?
[ "${rc}" != "0" ] || fail "resync of a table with no primary key should refuse"
echo "   unqualified, unselected and key-less tables all refused"

say "10) --no-lock resyncs too, on a server that cannot FLUSH TABLES WITH READ LOCK"
my_root -e "REVOKE RELOAD ON *.* FROM 'lb'@'%'; FLUSH PRIVILEGES;"
dst_psql -c "UPDATE app.orders SET note = 'CORRUPT2' WHERE id BETWEEN 7000 AND 7500" >/dev/null
rc=0
"${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.orders >"${WORKDIR}/nolock-fail.log" 2>&1 || rc=$?
[ "${rc}" != "0" ] || fail "resync succeeded without RELOAD, so it cannot have taken the lock"
grep -q -- "--no-lock" "${WORKDIR}/nolock-fail.log" \
  || { cat "${WORKDIR}/nolock-fail.log"; fail "the failure did not point at --no-lock"; }
out3=$("${BIN}" resync --config "${WORKDIR}/pipe.toml" --table app.orders --no-lock \
         --drop-replaced --verbose 2>&1) || { echo "${out3}"; fail "--no-lock resync failed"; }
echo "${out3}" | grep -q "delivered twice" \
  || fail "--no-lock did not state that its window is doubly delivered"
echo "${out3}" | grep -q "kept as" && fail "--drop-replaced still kept the old table"
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null 2>&1 || true
compare "--no-lock resync" orders
gone2=$(dst_psql -tAc "SELECT count(*) FROM app.orders WHERE note = 'CORRUPT2'")
[ "${gone2}" = "0" ] || fail "${gone2} damaged rows survived the --no-lock resync"
echo "   repaired, and the replaced copy was dropped as asked"

say "MySQL resync rig passed (live swap, guard, both lock modes, refusals)"
