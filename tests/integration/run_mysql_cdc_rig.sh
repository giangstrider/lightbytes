#!/usr/bin/env bash
# End-to-end MySQL -> Postgres CDC rig.
#
# The MySQL analogue of run_cdc_rig.sh, and it tests three things that rig cannot:
#
#  * **Binlog rotation.** The server runs with max_binlog_size at its 4096-byte floor,
#    so a modest workload produces a hundred-plus files. A MySQL position is a file
#    sequence packed above a byte offset, and an offset alone repeats on every rotation
#    — so without the sequence, offset 100 in a new file sorts below offset 5000 in the
#    old one and the sink's replay guard silently discards live rows. This rig is the
#    only thing that produces that state.
#  * **Unselected traffic.** The binlog is server-wide: there is no publication to
#    constrain it, so every write to every schema arrives and is filtered client-side.
#    A second table is written in lockstep with the first and must never appear at the
#    destination — and, just as importantly, its transactions must still be recorded as
#    consumed, or every restart re-reads them.
#  * **Cross-engine value fidelity.** md5(source) == md5(target) cannot be a raw
#    comparison here: the two servers render the same value differently. The digest is
#    built from explicit per-type expressions on both sides, which is where the real
#    work is.
#
# Usage: tests/integration/run_mysql_cdc_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=$(cd "$(dirname "${1:?usage: run_mysql_cdc_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-my-src-$$"
DST="lb-my-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15341}
DST_PORT=${DST_PORT:-15342}
RESTARTS=${RESTARTS:-5}
ROWS=${ROWS:-300}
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
# `mysql` warns on every invocation about the password being on the command line. That
# one line is dropped and everything else on stderr is kept: swallowing all of it turns
# a SQL error into a bare `set -e` exit with no message.
drop_pw_warning() { grep -v '^mysql: \[Warning\] Using a password' >&2 || true; }
my() {
  docker exec -i "${SRC}" mysql -ulb -plbpass -D app --batch --raw "$@" 2> >(drop_pw_warning)
}
my_root() {
  docker exec -i "${SRC}" mysql -uroot -plbroot --batch --raw "$@" 2> >(drop_pw_warning)
}
dst_psql() { docker exec -i "${DST}" psql -U lb -d target -v ON_ERROR_STOP=1 "$@"; }

say "starting mysql:${MYSQL_VERSION} source + postgres:${PG_VERSION} target"
# binlog_row_metadata=FULL is required, not preferred: without it a row event carries no
# column names and the only alternative is reading information_schema, which races the
# position being decoded. max_binlog_size is at its documented 4096 floor so the
# workload below rotates constantly.
docker run -d --name "${SRC}" \
  -e MYSQL_ROOT_PASSWORD=lbroot -e MYSQL_DATABASE=app \
  -e MYSQL_USER=lb -e MYSQL_PASSWORD=lbpass \
  -p "${SRC_PORT}:3306" "mysql:${MYSQL_VERSION}" \
  --server-id=1 --log-bin=binlog --binlog-format=ROW --binlog-row-image=FULL \
  --binlog-row-metadata=FULL --gtid-mode=ON --enforce-gtid-consistency=ON \
  --max-binlog-size=4096 >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=target \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null

# pg_isready lies during initdb and mysqladmin ping answers before the database exists,
# so both readiness checks query the database itself.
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
my_root -e "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lb'@'%'; FLUSH PRIVILEGES;"

say "provisioning source schema"
my <<'SQL'
CREATE TABLE users (
  id       BIGINT PRIMARY KEY,
  email    VARCHAR(200),
  score    DECIMAL(12,2),
  ratio    DOUBLE,
  bio      TEXT,
  created  DATETIME(3),
  stamped  TIMESTAMP(6) NULL,
  elapsed  TIME(2),
  born     DATE,
  hits     INT UNSIGNED,
  tiny     TINYINT
) ENGINE=InnoDB;
-- Written in lockstep with `users` and never selected. Its rows must not reach the
-- destination, and its transactions must still be consumed.
CREATE TABLE untracked (id BIGINT PRIMARY KEY, pad TEXT) ENGINE=InnoDB;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "mysql_cdc_rig"

[source]
kind = "mysql"

[source.mysql]
host = "127.0.0.1"
port = ${SRC_PORT}
user = "lb"
password = "lbpass"
database = "app"
server_id = 4242
tls = "preferred"

[sink]
kind = "postgres"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[tables]
include = ["app.users"]
TOML

replicate() {
  "${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up "$@"
}

# The heart of the rig. The same row rendered by two different servers is not the same
# text, so every column gets an explicit expression on each side and the two are pinned
# against each other. Per-row md5 first, then an md5 over the sorted row digests: that
# way no aggregate has to carry megabytes (MySQL's group_concat_max_len defaults to 1024
# and truncates SILENTLY, which reads as a data mismatch), and the row order cannot
# differ because the digests are what is sorted.
#
# chr(31) separates columns and chr(30) stands in for NULL, so an empty string and a
# NULL cannot collide — three cell states, not two, applies to the test as well.
MY_ROW="MD5(CONCAT_WS(0x1f,
  id,
  IFNULL(email,0x1e),
  IFNULL(score,0x1e),
  IFNULL(ratio,0x1e),
  IFNULL(MD5(bio),0x1e),
  IFNULL(DATE_FORMAT(created,'%Y-%m-%d %H:%i:%s.%f'),0x1e),
  IFNULL(DATE_FORMAT(stamped,'%Y-%m-%d %H:%i:%s.%f'),0x1e),
  -- MySQL TIME is a signed duration spanning -838:59:59..838:59:59, so it lands in a
  -- Postgres interval. Comparing total seconds sidesteps two renderings that will never
  -- agree on text: TIME_TO_SEC truncates toward zero, hence the sign-aware fraction.
  IFNULL(ROUND(TIME_TO_SEC(elapsed) + SIGN(TIME_TO_SEC(elapsed)) * MICROSECOND(elapsed) / 1000000, 2), 0x1e),
  IFNULL(DATE_FORMAT(born,'%Y-%m-%d'),0x1e),
  IFNULL(hits,0x1e),
  IFNULL(tiny,0x1e)))"
PG_ROW="md5(concat_ws(chr(31),
  id,
  coalesce(email,chr(30)),
  coalesce(score::text,chr(30)),
  -- Identical doubles, different spelling: MySQL writes 1.7976931348623157e308 and
  -- Postgres 1.7976931348623157e+308. Both are shortest-round-trip renderings of the
  -- same bits, so the '+' is normalised away rather than treated as a data difference.
  coalesce(replace(ratio::text, 'e+', 'e'), chr(30)),
  coalesce(md5(bio),chr(30)),
  coalesce(to_char(created,'YYYY-MM-DD HH24:MI:SS.US'),chr(30)),
  coalesce(to_char(stamped,'YYYY-MM-DD HH24:MI:SS.US'),chr(30)),
  -- MySQL TIME is a signed duration, so it lands in an interval. Rendered back to
  -- MySQL's own [-]HH:MM:SS.ff spelling, which is what the source side prints.
  coalesce(round(extract(epoch from elapsed)::numeric, 2)::text, chr(30)),
  coalesce(to_char(born, 'YYYY-MM-DD'), chr(30)),
  coalesce(hits::text, chr(30)),
  coalesce(tiny::text, chr(30))))"

compare() {
  local label=$1 s d
  # The session time zone is pinned to UTC because a TIMESTAMP is stored as UTC seconds
  # and the binlog decoder has no session: applying a zone here would make the same row
  # read differently depending on who asked.
  s=$(my -N -e "SET SESSION group_concat_max_len = 4294967295, time_zone = '+00:00';
                SELECT CONCAT(COUNT(*),':',IFNULL(MD5(GROUP_CONCAT(r ORDER BY r SEPARATOR ',')),'-'))
                  FROM (SELECT ${MY_ROW} AS r FROM users) x")
  d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(r, ',' ORDER BY r COLLATE \"C\")),'-')
                       FROM (SELECT ${PG_ROW} AS r FROM app.users) x")
  if [ "$s" != "$d" ]; then
    echo "MISMATCH after ${label}:"
    echo "  source: $s"
    echo "  target: $d"
    # Name the rows that differ. Dumping the first ten instead is nearly useless: the
    # rows that disagree are usually the boundary values at the end, and a wall of
    # matching rows reads as "everything is broken" when one column of one row is.
    my -N -e "SET SESSION time_zone = '+00:00';
              SELECT CONCAT(id, ' ', ${MY_ROW}) FROM users ORDER BY id" | sort > "${WORKDIR}/src.rows"
    dst_psql -tAc "SELECT id || ' ' || ${PG_ROW} FROM app.users ORDER BY id" | sort > "${WORKDIR}/dst.rows"
    echo "  differing ids (< source only, > target only):"
    diff "${WORKDIR}/src.rows" "${WORKDIR}/dst.rows" | head -20 || true
    for bad in $(diff "${WORKDIR}/src.rows" "${WORKDIR}/dst.rows" \
                   | awk '/^[<>]/ {print $2}' | sort -u | head -3); do
      echo "  --- id ${bad}"
      my -e "SELECT * FROM users WHERE id = ${bad}" || true
      dst_psql -xc "SELECT * FROM app.users WHERE id = ${bad}" || true
    done
    exit 1
  fi
  echo "   users: ${s} (identical)"
  # A rendering-immune second check: a digest agreeing for the wrong reason (both sides
  # empty, both truncated) would pass the one above.
  local sn dn
  sn=$(my -N -e "SELECT CONCAT(COUNT(*),'/',IFNULL(SUM(id),0),'/',IFNULL(SUM(hits),0)) FROM users")
  dn=$(dst_psql -tAc "SELECT count(*)||'/'||coalesce(sum(id),0)||'/'||coalesce(sum(hits),0) FROM app.users")
  if [ "$sn" != "$dn" ]; then
    echo "MISMATCH in the rendering-immune totals after ${label}: ${sn} vs ${dn}"
    exit 1
  fi
}

# One transaction per row, generated here rather than in a stored procedure: a procedure
# body needs a DELIMITER change to survive the client, and the transaction-per-row shape
# is the point — it is what makes the log rotate often and makes a mid-stream kill land
# inside a transaction rather than between runs.
seed() {
  local from=$1 to=$2 i
  : > "${WORKDIR}/seed.sql"
  for ((i = from; i <= to; i++)); do
    cat >> "${WORKDIR}/seed.sql" <<SQL
START TRANSACTION;
INSERT INTO users VALUES (
  ${i}, CONCAT('user',${i},'@x.io'), ${i} * 1.37, ${i} / 7.0,
  REPEAT(SHA2(${i},256), 20), '2026-07-28 01:02:03.456',
  FROM_UNIXTIME(1700000000 + ${i}), SEC_TO_TIME(${i} % 86399),
  DATE_ADD('1990-01-01', INTERVAL ${i} DAY), 4294967295 - ${i},
  IF(${i} % 3 = 0, -128, 127));
INSERT INTO untracked VALUES (${i}, REPEAT('p', 400));
COMMIT;
SQL
  done
  my < "${WORKDIR}/seed.sql"
}

say "1) initial workload: ${ROWS} transactions, interleaved with an unselected table"
seed 1 "${ROWS}"
files=$(my_root -N -e "SHOW BINARY LOGS" | wc -l | tr -d ' ')
echo "   source produced ${files} binlog file(s)"
# The rotation claim has to be true for the rest of the rig to mean anything.
if [ "${files}" -lt 10 ]; then
  echo "only ${files} binlog files: this rig's whole point is crossing rotations, and"
  echo "with a single file the packed file sequence is never exercised. Fix the fixture."
  exit 1
fi
replicate --verbose
compare "initial workload"

say "2) NULLs, boundary values and the empty string"
my <<'SQL'
INSERT INTO users VALUES
  (900001, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (900002, '', 0.00, 0, '', '1000-01-01 00:00:00.000', '1970-01-02 00:00:00.000001',
   -- The extremes of TIME's documented range. The fraction has to stay inside it:
   -- 838:59:59.99 is past the maximum and MySQL rejects it outright.
   '-838:59:58.99', '1000-01-01', 0, -128),
  (900003, 'max@x.io', 9999999999.99, 1.7976931348623157e308, REPEAT('z', 60000),
   '9999-12-31 23:59:59.999', '2038-01-19 03:14:07.999999', '838:59:58.99',
   '9999-12-31', 4294967295, 127);
SQL
replicate
compare "boundary values"

say "3) updates and deletes"
my <<'SQL'
START TRANSACTION;
UPDATE users SET score = score + 1000, email = CONCAT('u', id, '@y.io') WHERE id % 5 = 0;
UPDATE users SET email = NULL, bio = NULL WHERE id % 11 = 0;
UPDATE users SET bio = REPEAT(SHA2(CONCAT('v2-', id), 256), 25) WHERE id % 7 = 0;
DELETE FROM users WHERE id % 13 = 0;
COMMIT;
SQL
replicate
compare "updates and deletes"

say "4) the unselected table never reached the destination"
leaked=$(dst_psql -tAc "SELECT count(*) FROM information_schema.tables
                          WHERE table_schema = 'app' AND table_name = 'untracked'")
if [ "${leaked}" != "0" ]; then
  echo "app.untracked exists at the destination: client-side filtering did not hold"
  exit 1
fi
# ...and it genuinely had traffic, or this phase proves nothing.
untracked_rows=$(my -N -e "SELECT COUNT(*) FROM untracked")
if [ "${untracked_rows}" -lt 10 ]; then
  echo "only ${untracked_rows} rows in the unselected table: nothing was filtered, so"
  echo "this phase would pass vacuously"
  exit 1
fi
echo "   ${untracked_rows} unselected rows written, none replicated"

say "5) the recorded position carries a file sequence and a hole-free GTID set"
progress=$(dst_psql -tAc "SELECT last_applied_position FROM lightbytes.apply_progress
                            WHERE pipeline_id = 'mysql_cdc_rig'")
kind=$(dst_psql -tAc "SELECT position_kind FROM lightbytes.apply_progress
                        WHERE pipeline_id = 'mysql_cdc_rig'")
echo "   position_kind=${kind} position=${progress}"
if [ "${kind}" != "2" ]; then
  echo "position_kind is ${kind}, not 2 (mysql_binlog). A MySQL ordinal stored as a"
  echo "Postgres LSN reads back as a different number and silently satisfies the"
  echo "sink's replay guard for every real ordinal below it."
  exit 1
fi
ordinal=${progress%%|*}
gtids=${progress#*|}
# The ordinal is file_sequence << 40 | offset. With a hundred rotations behind us the
# high bits must be set; if they are not, positions from different files collide.
seq_hi=$(( ordinal >> 40 ))
if [ "${seq_hi}" -lt 2 ]; then
  echo "the recorded ordinal ${ordinal} has file sequence ${seq_hi}: the binlog file"
  echo "number is not packed into the position, so an offset in a new file sorts below"
  echo "an offset in the old one and the replay guard drops live rows."
  exit 1
fi
echo "   file sequence ${seq_hi} packed into the ordinal"
# A hole in the applied set is not a correctness bug — the server resends what is
# missing and the filter drops it again — but it is unbounded waste: with most tables
# unselected, the holes ARE the bulk of the binlog, and they are re-read on every
# restart forever. The set must therefore cover every transaction we consumed, not just
# the ones that produced rows.
case "${gtids}" in
  *:*-*) : ;;                                  # at least one range, so it coalesced
  *) echo "the applied GTID set '${gtids}' is not a coalesced range: transactions that"
     echo "staged no rows (DDL, and every write to an unselected table) were consumed"
     echo "but not recorded, so each restart re-reads all of them."
     exit 1 ;;
esac
if printf '%s' "${gtids}" | grep -qE ':[0-9]+(-[0-9]+)?:'; then
  echo "the applied GTID set '${gtids}' has a hole (two intervals for one uuid)."
  echo "Every restart will re-read everything between them."
  exit 1
fi
echo "   GTID set is one contiguous range: ${gtids}"

say "6) ${RESTARTS} hard kills mid-stream"
for i in $(seq 1 "${RESTARTS}"); do
  # Enough concurrent traffic that the kill lands mid-stream rather than after.
  seed $(( 1000 + i * 1000 )) $(( 1000 + i * 1000 + 120 )) &
  seeder=$!
  "${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" >"${WORKDIR}/run.${i}.log" 2>&1 &
  pid=$!
  sleep 3
  # The kill must actually interrupt something: a rig phase that kills an already
  # finished process tests nothing, which is how the snapshot resume rig was vacuous.
  if ! kill -0 "${pid}" 2>/dev/null; then
    echo "the pipeline had already exited before restart ${i} — nothing was interrupted"
    cat "${WORKDIR}/run.${i}.log"
    exit 1
  fi
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  wait "${seeder}" 2>/dev/null || true
  echo "   restart ${i}: killed mid-stream"
done
replicate
compare "${RESTARTS} hard kills"

say "7) replay safety: run again with nothing new — must be a no-op"
out=$(replicate)
echo "   ${out}"
case "${out}" in
  *rows_applied=0*) echo "   nothing re-applied" ;;
  *) echo "a run with no new source changes applied rows: the replay guard did not hold"
     exit 1 ;;
esac
compare "redundant run"

say "8) post-crash workload continues cleanly"
seed 20000 20150
my -e "UPDATE users SET score = score + 1 WHERE id > 20100"
replicate
compare "post-crash workload"

say "MySQL CDC rig passed (mysql:${MYSQL_VERSION} -> postgres:${PG_VERSION}, ${files}+ binlog files, ${RESTARTS} hard restarts)"
