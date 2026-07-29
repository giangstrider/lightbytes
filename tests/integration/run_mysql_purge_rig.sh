#!/usr/bin/env bash
# MySQL `check`, `setup-source`, `status`, `doctor` — and the purge that is MySQL's
# analogue of slot invalidation.
#
# The Postgres invalidation rig exists because that path was broken on PG16 for as long
# as no rig ran `status` and `doctor` against a real server. This is the same rig for
# MySQL, and it checks the same two states: healthy, and history-lost.
#
# It also does something the Postgres side cannot: **cross-checks our own resume decision
# against the server's**. `GTID_SUBSET(gtid_purged, applied)` is the exact condition MySQL
# itself evaluates when deciding whether a replica may connect, so the rig asks the server
# for its answer and requires ours to match. A set-containment bug is otherwise perfectly
# self-consistent — it just resnapshots healthy pipelines, or resumes past data that is
# gone.
#
# Usage: tests/integration/run_mysql_purge_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=$(cd "$(dirname "${1:?usage: run_mysql_purge_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-myp-src-$$"
DST="lb-myp-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15361}
DST_PORT=${DST_PORT:-15362}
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
  --binlog-row-metadata=FULL --gtid-mode=ON --enforce-gtid-consistency=ON \
  --max-binlog-size=4096 >/dev/null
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
my_root -e "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lb'@'%'; FLUSH PRIVILEGES;"
my -e "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR(100)) ENGINE=InnoDB;"

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "mysql_purge_rig"

[source]
kind = "mysql"

[source.mysql]
host = "127.0.0.1"
port = ${SRC_PORT}
user = "lb"
password = "lbpass"
database = "app"
server_id = 4243
tls = "preferred"

[sink]
kind = "postgres"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[recovery]
on_slot_invalidation = "fail"

[tables]
include = ["app.users"]
TOML

lb() { "${LIGHTBYTES_BIN}" "$@" --config "${WORKDIR}/pipe.toml"; }

say "0) a source-side query failure exits with a SOURCE code, not a sink one"
# An `ErrorClass` IS the process exit code — `source_connectivity` is 11, `sink_apply` is 17 — and
# scripts match on them to decide which half of a pipeline to page about. The MySQL connection used
# to hard-code `sink_apply` for any server-side ERR packet, so a failed query against the SOURCE
# reported that the DESTINATION had rejected a batch. The connection stored the caller's class and
# never read it.
#
# Provoking it takes some care, and the care is the point. Revoking SELECT and running `snapshot`
# fails on FLUSH TABLES WITH READ LOCK instead — an error the snapshot wraps with its own class, so
# the generic query path is never reached and the assertion below passes with the bug still in.
# That is what the first version of this phase did.
#
# So: `--no-lock` to skip the FTWRL, and INSERT granted so the table stays visible in
# information_schema — otherwise the planner reports a missing table rather than a refused read. The
# statement that then fails is the data SELECT itself, which is exactly the path that was
# misclassified.
# The GRANT is a no-op — this user already has INSERT — and is here so the phase does not depend on
# that. Only SELECT is revoked, and only SELECT is restored: revoking INSERT afterwards took a
# privilege the rig's own workload needs and broke every phase below.
my_root -e "GRANT INSERT ON app.* TO 'lb'@'%'; REVOKE SELECT ON app.* FROM 'lb'@'%'; FLUSH PRIVILEGES;"
set +e
lb snapshot --no-lock > "${WORKDIR}/snap.norights" 2>&1
scode=$?
set -e
my_root -e "GRANT SELECT ON app.* TO 'lb'@'%'; FLUSH PRIVILEGES;"

if [ "${scode}" = "0" ]; then
  echo "snapshot succeeded with SELECT revoked, so no query error was provoked and this phase"
  echo "verifies nothing:"
  cat "${WORKDIR}/snap.norights"
  exit 1
fi
if [ "${scode}" = "17" ]; then
  echo "a source-side query failure exited 17 (sink_apply), which tells an operator their"
  echo "destination rejected a batch when their source refused a SELECT:"
  cat "${WORKDIR}/snap.norights"
  exit 1
fi
case "${scode}" in
  11|12) echo "   source failure exited ${scode} (a source class), not 17 (sink_apply)"
         echo "   message: $(head -2 "${WORKDIR}/snap.norights" | tr '\n' ' ' | cut -c1-160)" ;;
  *) echo "unexpected exit ${scode} for a source-side query failure:"
     cat "${WORKDIR}/snap.norights"; exit 1 ;;
esac
# And the message has to name the source, or the exit code is the only clue an operator gets.
grep -qiE "denied|privilege" "${WORKDIR}/snap.norights" \
  || { echo "the failure named neither the privilege nor the statement:"
       cat "${WORKDIR}/snap.norights"; exit 1; }
# And it must NOT be the lock error, or this phase is testing the wrapper again rather than the
# query path it exists for.
if grep -q "FLUSH TABLES WITH READ LOCK" "${WORKDIR}/snap.norights"; then
  echo "the snapshot failed on the read lock, not on a query, so the classification of a"
  echo "server-side query error is still unverified:"
  cat "${WORKDIR}/snap.norights"
  exit 1
fi

say "1) check passes on a correctly configured server"
if ! lb check > "${WORKDIR}/check.out" 2>&1; then
  echo "check failed on a server that satisfies every requirement:"
  cat "${WORKDIR}/check.out"
  exit 1
fi
cat "${WORKDIR}/check.out"
# A preflight that reports a raw server error as its detail passes while telling the
# operator nothing. The Postgres check rig fails on this and so does this one.
if grep -qE 'ERROR|SQLSTATE' "${WORKDIR}/check.out"; then
  echo "a preflight detail contains a raw server error rather than an explanation"
  exit 1
fi
# ...and it must actually have run the server-side checks, not skipped them.
for required in binlog_row_metadata binlog_row_image gtid_mode binlog_format; do
  grep -q "${required}" "${WORKDIR}/check.out" || {
    echo "check never reported ${required}: the server-side preflights did not run"
    exit 1
  }
done
echo "   all four required settings reported"

say "2) check FAILS, by name, when a required setting is wrong"
# Every one of these fails silently into plausible wrong values at decode time, which is
# exactly why they are preflights. Flipping one at runtime is the only way to prove the
# check is load-bearing rather than decorative.
my_root -e "SET GLOBAL binlog_row_metadata = 'MINIMAL'"
set +e
lb check > "${WORKDIR}/check.bad" 2>&1
code=$?
set -e
if [ "${code}" = "0" ]; then
  echo "check passed with binlog_row_metadata=MINIMAL, which produces columns matched by"
  echo "position and unsigned integers decoded as negative:"
  cat "${WORKDIR}/check.bad"
  exit 1
fi
grep -q "binlog_row_metadata" "${WORKDIR}/check.bad" || {
  echo "check failed but did not name binlog_row_metadata:"; cat "${WORKDIR}/check.bad"; exit 1; }
grep -q "SET GLOBAL binlog_row_metadata" "${WORKDIR}/check.bad" || {
  echo "check named the setting but not the statement that fixes it"; exit 1; }
echo "   refused with the remediation (exit ${code})"
my_root -e "SET GLOBAL binlog_row_metadata = 'FULL'"

say "3) setup-source says plainly that it has nothing to create"
lb setup-source > "${WORKDIR}/setup.out" 2>&1 || {
  echo "setup-source failed on a valid configuration:"; cat "${WORKDIR}/setup.out"; exit 1; }
cat "${WORKDIR}/setup.out"
grep -qi "nothing to create\|server-wide" "${WORKDIR}/setup.out" || {
  echo "setup-source did not explain that there is nothing to create for MySQL — it must"
  echo "not imply it provisioned something"
  exit 1
}

say "4) replicate, then status and doctor must report health"
my -e "INSERT INTO users VALUES (1,'a'),(2,'b'),(3,'c');"
lb run --until-caught-up
lb status | tee "${WORKDIR}/status.out"
# The Postgres vocabulary must NOT appear: nothing reserves the binlog on our behalf, and
# calling it a slot with a restart_lsn misleads about the single most important
# operational difference.
if grep -qE "restart_lsn|confirmed_flush|wal_status" "${WORKDIR}/status.out"; then
  echo "status printed Postgres slot vocabulary for a MySQL source"
  exit 1
fi
grep -q "binlog" "${WORKDIR}/status.out" || { echo "status did not mention the binlog"; exit 1; }
grep -q "position still within the binlog" "${WORKDIR}/status.out" || {
  echo "status did not report the position as usable:"; cat "${WORKDIR}/status.out"; exit 1; }
lb doctor | tee "${WORKDIR}/doctor.out"
grep -q "pipeline is healthy" "${WORKDIR}/doctor.out" || {
  echo "doctor did not report a healthy pipeline:"; cat "${WORKDIR}/doctor.out"; exit 1; }

say "5) our resume verdict agrees with the server's own GTID_SUBSET"
applied=$(dst_psql -tAc "SELECT split_part(last_applied_position, '|', 2)
                           FROM lightbytes.apply_progress WHERE pipeline_id='mysql_purge_rig'")
if [ -z "${applied}" ]; then
  echo "no GTID set recorded, so this phase would prove nothing"
  exit 1
fi
echo "   applied: ${applied}"
# GTID_SUBSET(purged, applied) is exactly the condition MySQL evaluates itself when a
# replica connects. Asking the server means the test cannot agree with a bug in our own
# set arithmetic.
server_says=$(my_root -N -e "SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, '${applied}')")
echo "   GTID_SUBSET(gtid_purged, applied) = ${server_says}  (1 means resumable)"
if [ "${server_says}" != "1" ]; then
  echo "the server says this position is NOT resumable, but status reported health"
  exit 1
fi

say "6) purge the binlog past the watermark: history is lost"
# Write more, do NOT replicate it, then purge. That leaves transactions the destination
# has never seen and the server no longer has — the one state that cannot be recovered by
# waiting, and the exact analogue of wal_status='lost'.
my -e "INSERT INTO users VALUES (4,'d'),(5,'e');"
my_root -e "FLUSH BINARY LOGS"
my -e "INSERT INTO users VALUES (6,'f');"
my_root -e "FLUSH BINARY LOGS"
newest=$(my_root -N -e "SHOW BINARY LOGS" | tail -1 | awk '{print $1}')
my_root -e "PURGE BINARY LOGS TO '${newest}'"
purged=$(my_root -N -e "SELECT @@GLOBAL.gtid_purged")
echo "   gtid_purged is now: ${purged}"
if [ -z "${purged}" ]; then
  echo "PURGE BINARY LOGS did not actually purge anything, so this phase is vacuous"
  exit 1
fi
# The server's own verdict must now be 0, or the fixture did not create the state.
server_says=$(my_root -N -e "SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, '${applied}')")
if [ "${server_says}" != "0" ]; then
  echo "the server still considers the recorded position resumable after the purge, so"
  echo "this phase does not test what it claims (GTID_SUBSET=${server_says})"
  exit 1
fi
echo "   server agrees the position is no longer resumable"

set +e
lb status > "${WORKDIR}/status.lost" 2>&1
set -e
cat "${WORKDIR}/status.lost"
grep -q "PURGED" "${WORKDIR}/status.lost" || {
  echo "status did not report the position as purged — this is the failure the whole"
  echo "assessment exists to detect"
  exit 1
}

set +e
lb doctor > "${WORKDIR}/doctor.lost" 2>&1
dcode=$?
set -e
cat "${WORKDIR}/doctor.lost"
grep -q "no longer in the binlog" "${WORKDIR}/doctor.lost" || {
  echo "doctor did not report the lost history"; exit 1; }
grep -q "lightbytes snapshot" "${WORKDIR}/doctor.lost" || {
  echo "doctor reported the problem without the remediation"; exit 1; }
if [ "${dcode}" != "13" ]; then
  echo "doctor exited ${dcode}, expected 13. The exit code is an operational contract:"
  echo "scripts match on 13 for 'position lost, resnapshot needed' across every source."
  exit 1
fi
echo "   doctor exited 13 with the remediation"

say "7) run refuses rather than silently skipping the missing transactions"
set +e
lb run --until-caught-up > "${WORKDIR}/run.lost" 2>&1
rcode=$?
set -e
cat "${WORKDIR}/run.lost"
if [ "${rcode}" = "0" ]; then
  echo "run succeeded against a purged position. The server would have started the dump"
  echo "later than asked and rows 4-6 would never arrive, with no error."
  exit 1
fi
# And the destination must be unchanged: refusing is only safe if it changed nothing.
rows=$(dst_psql -tAc "SELECT count(*) FROM app.users")
if [ "${rows}" != "3" ]; then
  echo "the destination has ${rows} rows, expected the 3 applied before the purge:"
  echo "a refused run must not have applied anything"
  exit 1
fi
echo "   refused (exit ${rcode}) and the destination is untouched"

say "MySQL purge rig passed (check, setup-source, status, doctor, error classes, and the purge path)"
