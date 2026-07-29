#!/usr/bin/env bash
# MySQL initial load, and the handoff from the load to CDC.
#
# The handoff is the whole point. MySQL has no exported snapshot, so the consistency has to
# be constructed: FLUSH TABLES WITH READ LOCK, read the position, open every worker's
# CONSISTENT SNAPSHOT under that same lock, unlock, seed the watermark. If it is off by one
# transaction in either direction the result is invisible — a gap loses rows that nothing
# will ever resend, and an overlap silently double-applies. So this rig writes
# **concurrently with the snapshot** and then requires md5(source) == md5(target).
#
# It also checks the claim the whole design rests on: a row copied by the snapshot and the
# same row arriving over CDC must be byte-identical. The rig proves it by updating every
# row after the load — every value at the destination then came through CDC — and requiring
# the digest to still match.
#
# Both lock modes are exercised, because --no-lock has a genuinely different argument (the
# window is delivered twice and absorbed by the keyed apply) and an untested fallback is
# not a fallback.
#
# Usage: tests/integration/run_mysql_snapshot_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=$(cd "$(dirname "${1:?usage: run_mysql_snapshot_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-mys-src-$$"
DST="lb-mys-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15371}
DST_PORT=${DST_PORT:-15372}
ROWS=${ROWS:-20000}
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
  [ "$i" = 90 ] && { echo "mysql never became ready"; exit 1; }
  sleep 2
done
for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${DST}" psql -h 127.0.0.1 -U lb -d target -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && { echo "postgres never became ready"; exit 1; }
  sleep 1
done
# RELOAD is what FLUSH TABLES WITH READ LOCK needs. Phase 4 takes it away again to prove
# the --no-lock path is reachable for a user who cannot have it.
my_root -e "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'lb'@'%';
            FLUSH PRIVILEGES;"

say "provisioning and seeding ${ROWS} rows"
my <<'SQL'
CREATE TABLE users (
  id      BIGINT PRIMARY KEY,
  email   VARCHAR(200),
  score   DECIMAL(12,2),
  bio     TEXT,
  created DATETIME(3),
  hits    INT UNSIGNED,
  huge    BIGINT UNSIGNED
) ENGINE=InnoDB;
-- A second table with a non-integer key, so the keyset-pagination path is exercised too.
CREATE TABLE tags (name VARCHAR(64) PRIMARY KEY, uses INT) ENGINE=InnoDB;
SQL
# Generated server-side: 20k rows through the client one statement at a time is minutes of
# nothing useful. A recursive CTE is MySQL 8's own generator.
my -e "SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO users
SELECT n, CONCAT('user',n,'@x.io'), n * 1.37, REPEAT(SHA2(n,256), 4),
       '2026-07-28 01:02:03.456', 4294967295 - n, 18446744073709551615 - n
FROM (WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < ${ROWS})
      SELECT n FROM seq) s;"
my -e "SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO tags
SELECT CONCAT('tag-', LPAD(n, 6, '0')), n
FROM (WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 500)
      SELECT n FROM seq) s;"

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "mysql_snapshot_rig"

[source]
kind = "mysql"

[source.mysql]
host = "127.0.0.1"
port = ${SRC_PORT}
user = "lb"
password = "lbpass"
database = "app"
server_id = 4244
tls = "preferred"

[sink]
kind = "postgres"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[tables]
include = ["app.users", "app.tags"]
TOML

lb() { "${LIGHTBYTES_BIN}" "$@" --config "${WORKDIR}/pipe.toml"; }

MY_ROW="MD5(CONCAT_WS(0x1f, id, IFNULL(email,0x1e), IFNULL(score,0x1e), IFNULL(MD5(bio),0x1e),
  IFNULL(DATE_FORMAT(created,'%Y-%m-%d %H:%i:%s.%f'),0x1e), IFNULL(hits,0x1e), IFNULL(huge,0x1e)))"
PG_ROW="md5(concat_ws(chr(31), id, coalesce(email,chr(30)), coalesce(score::text,chr(30)),
  coalesce(md5(bio),chr(30)), coalesce(to_char(created,'YYYY-MM-DD HH24:MI:SS.US'),chr(30)),
  coalesce(hits::text,chr(30)), coalesce(huge::text,chr(30))))"

compare() {
  local label=$1 s d
  s=$(my -N -e "SET SESSION group_concat_max_len = 4294967295, time_zone = '+00:00';
                SELECT CONCAT(COUNT(*),':',IFNULL(MD5(GROUP_CONCAT(r ORDER BY r SEPARATOR ',')),'-'))
                  FROM (SELECT ${MY_ROW} AS r FROM users) x")
  d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(r, ',' ORDER BY r COLLATE \"C\")),'-')
                       FROM (SELECT ${PG_ROW} AS r FROM app.users) x")
  if [ "$s" != "$d" ]; then
    echo "MISMATCH in users after ${label}:"
    echo "  source: $s"
    echo "  target: $d"
    my -N -e "SET SESSION time_zone = '+00:00';
              SELECT CONCAT(id,' ',${MY_ROW}) FROM users ORDER BY id" | sort > "${WORKDIR}/s.rows"
    dst_psql -tAc "SELECT id || ' ' || ${PG_ROW} FROM app.users ORDER BY id" | sort > "${WORKDIR}/d.rows"
    diff "${WORKDIR}/s.rows" "${WORKDIR}/d.rows" | head -10 || true
    exit 1
  fi
  echo "   users: ${s} (identical)"
  # The non-integer-key table goes through the keyset path, so it gets its own check.
  local st dt
  st=$(my -N -e "SET SESSION group_concat_max_len = 4294967295;
                 SELECT CONCAT(COUNT(*),':',IFNULL(MD5(GROUP_CONCAT(CONCAT_WS(0x1f,name,IFNULL(uses,0x1e))
                   ORDER BY name SEPARATOR ',')),'-')) FROM tags")
  dt=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(concat_ws(chr(31),name,
                        coalesce(uses::text,chr(30))), ',' ORDER BY name COLLATE \"C\")),'-') FROM app.tags")
  if [ "$st" != "$dt" ]; then
    echo "MISMATCH in tags (keyset path) after ${label}: ${st} vs ${dt}"
    exit 1
  fi
  echo "   tags:  ${st} (identical)"
}

say "1) snapshot under FLUSH TABLES WITH READ LOCK, with concurrent writes"
# Writes running throughout the snapshot are what make the handoff testable: with a quiet
# source, a gap and an overlap look the same as correctness.
(
  for i in $(seq 1 60); do
    docker exec -i "${SRC}" mysql -ulb -plbpass -D app -e "
      INSERT INTO users VALUES (${ROWS} + ${i}, 'concurrent${i}@x.io', ${i}, 'c', NOW(3), ${i}, ${i});
      UPDATE users SET score = score + 1 WHERE id = ${i};
      DELETE FROM users WHERE id = $(( 1000 + i ));" >/dev/null 2>&1 || true
    sleep 0.15
  done
) &
writer=$!
lb snapshot --workers 4 --rows-per-partition 1000 --verbose > "${WORKDIR}/snap.out" 2>&1 || {
  echo "snapshot failed:"; cat "${WORKDIR}/snap.out"; exit 1; }
tail -4 "${WORKDIR}/snap.out"
wait "${writer}" 2>/dev/null || true
grep -q "FLUSH TABLES WITH READ LOCK" "${WORKDIR}/snap.out" || {
  echo "the snapshot did not report taking the lock, so it may not have used it"; exit 1; }
# It must have partitioned, or the parallel path and the resume ledger are both untested.
parts=$(grep -oE 'partitions=[0-9]+' "${WORKDIR}/snap.out" | head -1 | cut -d= -f2)
if [ -z "${parts}" ] || [ "${parts}" -lt 4 ]; then
  echo "snapshot produced ${parts:-0} partitions; with ${ROWS} rows at 1000 per partition"
  echo "it must produce several, or the parallel copy is not being exercised"
  exit 1
fi
echo "   ${parts} partitions"

say "2) the watermark is a MySQL position, and CDC resumes from it with no gap"
kind=$(dst_psql -tAc "SELECT position_kind FROM lightbytes.apply_progress
                        WHERE pipeline_id='mysql_snapshot_rig'")
pos=$(dst_psql -tAc "SELECT last_applied_position FROM lightbytes.apply_progress
                       WHERE pipeline_id='mysql_snapshot_rig'")
echo "   seeded position_kind=${kind} position=${pos}"
if [ "${kind}" != "2" ]; then
  echo "the snapshot seeded position_kind=${kind}, not 2 (mysql_binlog). CDC would read the"
  echo "ordinal as a Postgres LSN and skip everything below it."
  exit 1
fi
lb run --until-caught-up --verbose | tail -2
compare "snapshot + CDC catch-up"

say "3) every value re-delivered over CDC still matches the snapshot's rendering"
# After this, every column at the destination was written by the CDC path. If the binlog
# decoder and the snapshot's SELECT render the same value differently, the digest breaks
# here and nowhere else.
my -e "UPDATE users SET email = CONCAT('v2-', email), score = score + 0.01,
                        bio = REPEAT(SHA2(CONCAT('v2',id),256), 4),
                        created = '2026-12-31 23:58:57.123',
                        hits = hits - 1, huge = huge - 1;"
my -e "UPDATE tags SET uses = uses + 1;"
lb run --until-caught-up | tail -1
compare "full CDC rewrite"

say "4) --no-lock works for a server that cannot FLUSH TABLES WITH READ LOCK"
my_root -e "REVOKE RELOAD ON *.* FROM 'lb'@'%'; FLUSH PRIVILEGES;"
# Without --no-lock it must fail, and say what to do about it, rather than proceeding with
# an inconsistent copy.
dst_psql -c "DROP SCHEMA app CASCADE; DROP SCHEMA lightbytes CASCADE;" >/dev/null
set +e
lb snapshot --workers 2 > "${WORKDIR}/snap.nolock-fail" 2>&1
code=$?
set -e
if [ "${code}" = "0" ]; then
  echo "snapshot succeeded without RELOAD: it cannot have taken the lock, so the copy and"
  echo "the recorded position are not the same instant"
  cat "${WORKDIR}/snap.nolock-fail"
  exit 1
fi
grep -q -- "--no-lock" "${WORKDIR}/snap.nolock-fail" || {
  echo "the failure did not point at --no-lock:"; cat "${WORKDIR}/snap.nolock-fail"; exit 1; }
echo "   refused and pointed at --no-lock (exit ${code})"

dst_psql -c "DROP SCHEMA IF EXISTS app CASCADE; DROP SCHEMA IF EXISTS lightbytes CASCADE;" >/dev/null
lb snapshot --workers 4 --rows-per-partition 1000 --no-lock --verbose > "${WORKDIR}/snap.nolock" 2>&1 || {
  echo "--no-lock snapshot failed:"; cat "${WORKDIR}/snap.nolock"; exit 1; }
grep -q "delivered twice" "${WORKDIR}/snap.nolock" || {
  echo "--no-lock did not state that the window is doubly delivered. That is the whole"
  echo "difference between the two modes and an operator has to be told."
  exit 1
}
lb run --until-caught-up | tail -1
compare "--no-lock snapshot + CDC"

say "5) resume: a partial snapshot continues rather than restarting"
# Enough data that the snapshot cannot finish inside the poll interval. At 20k rows it
# completed in well under a second and the kill always landed after the fact — which is
# exactly the vacuous-test trap, just with a different cause than a fixed sleep.
BULK=${BULK:-200000}
my -e "SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO users
SELECT 1000000 + n, CONCAT('bulk',n,'@x.io'), n * 1.37, REPEAT(SHA2(n,256), 4),
       '2026-07-28 01:02:03.456', 4294967295 - n, 18446744073709551615 - n
FROM (WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < ${BULK})
      SELECT n FROM seq) s;"
# Kept: the check below that the resume is not being handed an already-complete table needs it.
total_rows=$(my -N -e 'SELECT COUNT(*) FROM users')
echo "   grew the table to ${total_rows} rows"
dst_psql -c "DROP SCHEMA app CASCADE; DROP SCHEMA lightbytes CASCADE;" >/dev/null
lb snapshot --workers 1 --rows-per-partition 2000 --no-lock > "${WORKDIR}/snap.part" 2>&1 &
snap=$!
# Poll for the state we actually need — some partitions done, not all — rather than
# sleeping a fixed time. A fixed sleep is what made the Postgres snapshot resume rig
# vacuous: the snapshot finished before the kill and the phase tested nothing.
# The upper bound is the PLAN's own partition count, read from the ledger — not one derived
# from the row count. Partitions come from the KEY SPAN, not from how many rows sit in it
# (`information_schema.TABLES.TABLE_ROWS` is not a foundation, CLAUDE.md): 20100 rows spanning a
# million keys is 502 partitions, where rows/2000 predicts 12. With the row-derived bound the
# `done < total` half of the condition was false for most of the run, so a poll that first
# landed past it could never fire again and the phase blamed its own window — which is the CI
# failure it produced, and it read as a product bug rather than a rig one.
counts_sql="SELECT (SELECT count(*) FROM lightbytes.snapshot_plan
                      WHERE pipeline_id='mysql_snapshot_rig'),
                   (SELECT count(*) FROM lightbytes.snapshot_progress
                      WHERE pipeline_id='mysql_snapshot_rig')"
plan_counts() {
  # Both counts in ONE round trip: each `docker exec` costs enough that two of them measurably
  # widen the window this loop is trying to land inside.
  local raw
  raw=$(dst_psql -tAc "${counts_sql}" 2>/dev/null | tr '|' ' ') || raw=""
  planned=$(printf '%s' "${raw}" | awk '{print $1+0}')
  done_now=$(printf '%s' "${raw}" | awk '{print $2+0}')
}
interrupted=no
exited=no
planned=0
done_now=0
for _ in $(seq 1 200); do
  kill -0 "${snap}" 2>/dev/null || { exited=yes; break; }
  plan_counts
  if [ "${planned}" -gt 0 ] && [ "${done_now}" -ge 1 ] && [ "${done_now}" -lt "${planned}" ]; then
    kill -9 "${snap}" 2>/dev/null || true
    interrupted=yes
    break
  fi
  sleep 0.2
done
# Still running after the whole poll budget: kill it, or the `wait` below blocks forever on a
# snapshot that is simply slower than this phase expected.
if [ "${interrupted}" = "no" ] && [ "${exited}" = "no" ]; then
  kill -9 "${snap}" 2>/dev/null || true
fi
snap_status=0
wait "${snap}" 2>/dev/null || snap_status=$?
if [ "${interrupted}" != "yes" ]; then
  # Two very different failures reach this branch, and the timing one is only one of them: a
  # snapshot that DIED also stops being `kill -0`-able, and blaming the poll window for that
  # sends the next reader somewhere there is no bug. CI hit exactly this — "could never be
  # caught mid-flight", exit 1, and the snapshot's own output never printed — so the phase now
  # separates the two and shows the log either way.
  plan_counts
  if [ "${exited}" = "yes" ] && [ "${snap_status}" != "0" ]; then
    echo "the snapshot FAILED (exit ${snap_status}) rather than finishing too quickly to catch;"
    echo "${done_now}/${planned} partitions were recorded. Its output:"
    cat "${WORKDIR}/snap.part"
    exit 1
  fi
  echo "the snapshot could never be caught mid-flight — ${done_now}/${planned} partitions"
  echo "recorded, exit ${snap_status} — so this phase would be vacuous, the same trap the"
  echo "Postgres snapshot resume rig fell into. Raise BULK (currently ${BULK})."
  cat "${WORKDIR}/snap.part"
  exit 1
fi
partial=$(dst_psql -tAc "SELECT count(*) FROM lightbytes.snapshot_progress
                           WHERE pipeline_id='mysql_snapshot_rig'")
loaded=$(dst_psql -tAc "SELECT count(*) FROM app.users")
echo "   interrupted with ${partial} partition(s) done and ${loaded} row(s) loaded"
if [ "${partial}" = "0" ]; then
  echo "nothing was recorded as done, so the resume has nothing to skip"
  exit 1
fi
if [ "${loaded}" = "${total_rows}" ]; then
  echo "the whole table was already loaded, so the resume is not being tested"
  exit 1
fi
lb snapshot --workers 4 --resume --no-lock --verbose > "${WORKDIR}/snap.resume" 2>&1 || {
  echo "resume failed:"; cat "${WORKDIR}/snap.resume"; exit 1; }
grep -q "resuming a persisted plan" "${WORKDIR}/snap.resume" || {
  echo "the resume re-planned instead of replaying the persisted plan. Recomputed ranges"
  echo "do not mean the same rows as the ones recorded as done."
  exit 1
}
skipped=$(grep -oE 'skipped=[0-9]+' "${WORKDIR}/snap.resume" | head -1 | cut -d= -f2)
if [ -z "${skipped}" ] || [ "${skipped}" = "0" ]; then
  echo "the resume skipped nothing: completed partitions were copied again, which"
  echo "duplicates every row in them"
  exit 1
fi
echo "   resumed, skipping ${skipped} already-complete partition(s)"
lb run --until-caught-up | tail -1
compare "interrupted snapshot, resumed"

say "MySQL snapshot rig passed (both lock modes, integer and keyset chunking, resume)"
