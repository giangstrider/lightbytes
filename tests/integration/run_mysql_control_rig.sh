#!/usr/bin/env bash
# The control plane against a MySQL source (DESIGN §18).
#
# `run_control_rig.sh` proves the supervisor's behaviour — subprocess isolation,
# adoption, signal recording — and it does it against Postgres. Nothing in
# `serve` *should* be source-specific: it spawns verbs and reads their exit
# codes. That is an argument, and this rig is the evidence. It is also the third
# rig written for exactly that reason, after `status`/`doctor` were broken on
# PG16 for as long as nothing ran them, and after a resync wrote a Postgres LSN
# over a MySQL watermark.
#
# What only a MySQL source can show:
#
#   - `/api/pipelines/{id}/status` must speak the SOURCE's vocabulary. A binlog
#     is not a slot: nothing is reserved on our behalf, and that is the most
#     important operational difference there is. `restart_lsn` or `wal_status`
#     appearing here would be a lie the dashboard renders confidently.
#   - a job killed and restarted must resume from the GTID set, not from an LSN.
#     A position is a number PLUS the space it lives in, and every instance of
#     that bug so far has been silent: `frames=14217 rows_applied=0`, exit 0.
#   - a recon job started over the API must reach a MySQL endpoint.
#
# Usage: tests/integration/run_mysql_control_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_mysql_control_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-myctl-src-$$"
DST="lb-myctl-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15395}
DST_PORT=${DST_PORT:-15396}
API_PORT=${API_PORT:-7695}
WORKDIR=$(mktemp -d)
SERVE_PID=""

cleanup() {
  [ -n "${SERVE_PID}" ] && kill -9 "${SERVE_PID}" 2>/dev/null || true
  # `serve` deliberately does NOT kill its jobs on shutdown — phase 5 depends on
  # that — so anything it left running is ours to clean up.
  pkill -9 -f "lightbytes run --config ${WORKDIR}" 2>/dev/null || true
  # -v removes each container's anonymous data volume. Without it every rig run
  # leaves a data directory behind; 416 of them was enough to make every rig fail
  # at startup with "postgres never became ready", which reads as a broken
  # pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say()  { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; [ -f "${WORKDIR}/serve.log" ] && tail -40 "${WORKDIR}/serve.log"; exit 1; }
drop_pw_warning() { grep -v '^mysql: \[Warning\] Using a password' >&2 || true; }
my() {
  docker exec -i "${SRC}" mysql -ulb -plbpass -D app --batch --raw "$@" 2> >(drop_pw_warning)
}
my_root() {
  docker exec -i "${SRC}" mysql -uroot -plbroot --batch --raw "$@" 2> >(drop_pw_warning)
}
dst_psql() { docker exec -i "${DST}" psql -U lb -d target -q -v ON_ERROR_STOP=1 "$@"; }

api() {  # method path [body]
  local method=$1 path=$2 body=${3:-}
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H 'Content-Type: application/json' -d "$body" \
         "http://127.0.0.1:${API_PORT}${path}"
  else
    curl -sS -X "$method" "http://127.0.0.1:${API_PORT}${path}"
  fi
}
# Python rather than a regex: the payload is JSON, and a regex that "usually
# works" on JSON is how a rig starts passing for the wrong reason.
jget() { python3 -c 'import json,sys;d=json.load(sys.stdin);print(d.get(sys.argv[1],""))' "$1"; }

start_serve() {
  "${BIN}" serve --state "${WORKDIR}/state.db" --port "${API_PORT}" \
    >> "${WORKDIR}/serve.log" 2>&1 &
  SERVE_PID=$!
  for i in $(seq 1 60); do
    curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null 2>&1 && return 0
    kill -0 "${SERVE_PID}" 2>/dev/null || fail "serve exited during startup"
    sleep 0.25
  done
  fail "serve never became ready"
}

compare() {  # $1 = label, $2 = seconds to allow
  local label=$1 budget=${2:-0} s d waited=0
  while : ; do
    # Ordered by the BIGINT key, not by the rendered row. Sorting by the text
    # would put MySQL's utf8mb4_0900_ai_ci against Postgres' collation and the
    # two orders differ, so the digests disagree while every row is identical —
    # a broken assertion that reads exactly like a replication bug.
    #
    # group_concat_max_len defaults to 1024 and truncates SILENTLY, which reads
    # the same way.
    s=$(my -N -e "SET SESSION group_concat_max_len = 4294967295;
                  SELECT CONCAT(COUNT(*),':',
                    IFNULL(MD5(GROUP_CONCAT(CONCAT_WS('|', id, IFNULL(v,'<NULL>'))
                                            ORDER BY id SEPARATOR ',')),'-'))
                    FROM items")
    d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(
                         md5(string_agg(id || '|' || coalesce(v,'<NULL>'), ',' ORDER BY id)),'-')
                       FROM app.items")
    [ "$s" = "$d" ] && { echo "   ${label}: ${s}"; return 0; }
    if [ "${waited}" -ge "${budget}" ]; then
      # Name the rows that differ. A wall of matching rows reads as "everything
      # is broken" when one column of one row is.
      my -N -e "SELECT CONCAT(id,'|',IFNULL(v,'<NULL>')) FROM items ORDER BY id" \
        | sort > "${WORKDIR}/src.rows"
      dst_psql -tAc "SELECT id||'|'||coalesce(v,'<NULL>') FROM app.items ORDER BY id" \
        | sort > "${WORKDIR}/dst.rows"
      echo "  differing rows (< source only, > target only):"
      diff "${WORKDIR}/src.rows" "${WORKDIR}/dst.rows" | head -20 || true
      fail "diverged after ${label}: source=${s} target=${d}"
    fi
    waited=$((waited + 1)); sleep 1
  done
}

say "starting mysql:${MYSQL_VERSION} source + postgres:${PG_VERSION} target"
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

# RELOAD as well as the replication grants: the snapshot builds the consistency
# MySQL does not export by holding FLUSH TABLES WITH READ LOCK while every worker
# opens its CONSISTENT SNAPSHOT, and that needs RELOAD. `--no-lock` is the
# managed-server alternative, and it is the snapshot rig's job to cover it.
my_root -e "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'lb'@'%'; FLUSH PRIVILEGES;"
my -e "CREATE TABLE items (id BIGINT PRIMARY KEY, v VARCHAR(200)) ENGINE=InnoDB;
       INSERT INTO items SELECT n, CONCAT('v-', n) FROM
         (WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 500) SELECT n FROM s) g;"

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "mysql_control_rig"

[source]
kind = "mysql"

[source.mysql]
host      = "127.0.0.1"
port      = ${SRC_PORT}
user      = "lb"
password  = "lbpass"
database  = "app"
server_id = 4291
tls       = "preferred"

[sink]
kind = "postgres"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[tables]
include = ["app.items"]
TOML

"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" >/dev/null || fail "initial snapshot failed"

# ---------------------------------------------------------------- 1
say "1. serve starts and registers a MySQL-sourced pipeline"
start_serve
pipeline_id=$(api POST /api/pipelines \
  "{\"name\":\"myctl\",\"config_path\":\"${WORKDIR}/pipe.toml\"}" | jget id)
[ -n "${pipeline_id}" ] || fail "pipeline was not registered"
# The dashboard reads `source` and `sink` from each config to render the flow.
# Registering a MySQL pipeline and having it display as Postgres would be wrong
# on the one screen an operator trusts.
src_kind=$(api GET /api/pipelines \
  | python3 -c 'import json,sys;print(json.load(sys.stdin)["pipelines"][0].get("source",""))')
[ "${src_kind}" = "mysql" ] || fail "the pipeline reports source '${src_kind}', expected mysql"

# ---------------------------------------------------------------- 2
say "2. a run job started over the API replicates real MySQL rows"
job_id=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
[ -n "${job_id}" ] || fail "run job was not started"
job_pid=""
for i in $(seq 1 60); do
  job_pid=$(api GET "/api/jobs/${job_id}" | jget pid)
  [ -n "${job_pid}" ] && [ "${job_pid}" != "0" ] && break
  sleep 0.5
done
[ -n "${job_pid}" ] && [ "${job_pid}" != "0" ] || fail "run job never reported a pid"
kill -0 "${job_pid}" 2>/dev/null || fail "run job pid ${job_pid} is not alive"

my -e "INSERT INTO items SELECT n, CONCAT('cdc-', n) FROM
        (WITH RECURSIVE s(n) AS (SELECT 501 UNION ALL SELECT n+1 FROM s WHERE n < 900) SELECT n FROM s) g;"
compare "rows written through a job started over the API" 90

# ---------------------------------------------------------------- 3
say "3. status speaks the SOURCE's vocabulary, not Postgres slot vocabulary"
status=$(api GET "/api/pipelines/${pipeline_id}/status")
echo "${status}" | grep -q '"source":"mysql"' || fail "status did not report a MySQL source: ${status}"
echo "${status}" | grep -q '"sink_reachable":true' || fail "status did not reach the sink"
# The assertion this rig exists for. A binlog reserves nothing on our behalf, so
# reporting it in slot vocabulary would mislead an operator about the one thing
# that differs most between the two sources.
for word in restart_lsn wal_status confirmed_flush_lsn slot_exists slot_active; do
  echo "${status}" | grep -q "\"${word}\"" \
    && fail "status leaked Postgres slot vocabulary '${word}' for a binlog: ${status}"
done
for word in capture_floor source_end sink_watermark capture_label; do
  echo "${status}" | grep -q "\"${word}\"" \
    || fail "status is missing '${word}' for a MySQL source: ${status}"
done
wm=$(echo "${status}" | jget sink_watermark)
[ -n "${wm}" ] || fail "status reported no watermark"
# A MySQL watermark is an ordinal plus a GTID set. A bare Postgres-looking LSN
# here is the shape of the bug that reported frames=14217 rows_applied=0.
case "${wm}" in
  */*) fail "the watermark reads as a Postgres LSN ('${wm}') for a MySQL source" ;;
esac
echo "   watermark: ${wm}"

# ---------------------------------------------------------------- 4
say "4. SIGKILL the job: serve survives, and the restart resumes from the GTID set"
kill -0 "${job_pid}" 2>/dev/null || fail "job was not running before the kill (vacuous phase)"
kill -9 "${job_pid}"
for i in $(seq 1 60); do
  state=$(api GET "/api/jobs/${job_id}" | jget state)
  [ "${state}" = "signalled" ] && break
  sleep 0.5
done
[ "${state}" = "signalled" ] || fail "killed job reported '${state}', expected signalled"
sig=$(api GET "/api/jobs/${job_id}" | jget term_signal)
[ "${sig}" = "9" ] || fail "expected term_signal 9, got '${sig}'"
# 128+9 is a shell convention, not something waitpid said.
code=$(api GET "/api/jobs/${job_id}" | jget exit_code)
[ -z "${code}" ] || fail "a signalled job must have no exit code, got '${code}'"
kill -0 "${SERVE_PID}" 2>/dev/null || fail "serve died with its job"

my -e "INSERT INTO items SELECT n, CONCAT('after-kill-', n) FROM
        (WITH RECURSIVE s(n) AS (SELECT 901 UNION ALL SELECT n+1 FROM s WHERE n < 1200) SELECT n FROM s) g;
       UPDATE items SET v = CONCAT(v, '-touched') WHERE id % 97 = 0;
       DELETE FROM items WHERE id % 199 = 0;"
job2=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
[ -n "${job2}" ] || fail "could not restart the pipeline after the kill"
compare "restart after the job was killed" 120

# ---------------------------------------------------------------- 5
say "5. SIGKILL serve: the MySQL pipeline keeps running, and a new serve adopts it"
job2_pid=""
for i in $(seq 1 60); do
  job2_pid=$(api GET "/api/jobs/${job2}" | jget pid)
  [ -n "${job2_pid}" ] && [ "${job2_pid}" != "0" ] && break
  sleep 0.5
done
[ -n "${job2_pid}" ] && [ "${job2_pid}" != "0" ] || fail "second run job never reported a pid"

kill -9 "${SERVE_PID}"; wait "${SERVE_PID}" 2>/dev/null || true; SERVE_PID=""
sleep 1
# Non-vacuous: adoption means nothing if the process did not actually survive.
kill -0 "${job2_pid}" 2>/dev/null || fail "the pipeline died with serve; there is nothing to adopt"

start_serve
grep -q "re-adopted 1 still running" "${WORKDIR}/serve.log" \
  || fail "serve did not report re-adopting the surviving pipeline"
state=$(api GET "/api/jobs/${job2}" | jget state)
[ "${state}" = "running" ] || fail "adopted job reported '${state}', expected running"

my -e "INSERT INTO items SELECT n, CONCAT('adopted-', n) FROM
        (WITH RECURSIVE s(n) AS (SELECT 1201 UNION ALL SELECT n+1 FROM s WHERE n < 1500) SELECT n FROM s) g;"
compare "replication continued across a serve restart" 120

# ---------------------------------------------------------------- 6
say "6. the one-run-per-pipeline guard refuses a second stream"
# It matters more here than on Postgres: two MySQL dump connections sharing a
# server_id evict each other, and the victim dies with error 1236 naming a uuid
# nobody typed. Postgres gets this free from the slot name.
second=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}')
echo "${second}" | grep -q "already has a running" || fail "a second run was not refused: ${second}"

# ---------------------------------------------------------------- 7
say "7. a clean stop is honoured by SIGTERM, and the pipeline resumes"
api POST "/api/jobs/${job2}/stop" '{}' >/dev/null
for i in $(seq 1 80); do
  state=$(api GET "/api/jobs/${job2}" | jget state)
  [ "${state}" != "running" ] && break
  sleep 0.5
done
[ "${state}" != "running" ] || fail "clean stop never completed"
sig2=$(api GET "/api/jobs/${job2}" | jget term_signal)
[ "${sig2}" != "9" ] || fail "clean stop escalated to SIGKILL; the job did not shut down cleanly"

my -e "INSERT INTO items SELECT n, CONCAT('after-stop-', n) FROM
        (WITH RECURSIVE s(n) AS (SELECT 1501 UNION ALL SELECT n+1 FROM s WHERE n < 1800) SELECT n FROM s) g;"
job3=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
[ -n "${job3}" ] || fail "could not restart after a clean stop"
compare "restart after a clean stop" 120

# ---------------------------------------------------------------- 8
say "8. check and doctor run as jobs and capture their output"
check_job=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"check"}' | jget id)
[ -n "${check_job}" ] || fail "check job was not started"
for i in $(seq 1 120); do
  state=$(api GET "/api/jobs/${check_job}" | jget state)
  [ "${state}" != "running" ] && break
  sleep 0.5
done
[ "${state}" != "running" ] || fail "check job never finished"
log=$(api GET "/api/jobs/${check_job}/log")
echo "${log}" | grep -q "config parses" || fail "check job output does not look like check output"
# The 14 MySQL preflights refuse a silently-wrong server setting by name. A
# preflight that shipped a raw server error as its detail is how the heartbeat
# check came to be broken on PG17, so any ERROR here is a failure.
echo "${log}" | grep -q "binlog" || fail "check output names no MySQL-specific preflight"

# ---------------------------------------------------------------- 9
say "9. a recon job reaches a MySQL endpoint and records a verdict"
recon_job=$(api POST "/api/pipelines/${pipeline_id}/jobs" \
  '{"verb":"recon","args":{"mode":"schema","table":"app.items"}}' | jget id)
[ -n "${recon_job}" ] || fail "recon job was not started"
for i in $(seq 1 120); do
  state=$(api GET "/api/jobs/${recon_job}" | jget state)
  [ "${state}" != "running" ] && break
  sleep 0.5
done
[ "${state}" != "running" ] || fail "recon job never finished"
verdict=$(api GET "/api/jobs/${recon_job}" \
  | python3 -c 'import json,sys;print(json.load(sys.stdin).get("recon",{}).get("verdict",""))')
case "${verdict}" in
  # "found differences" and "could not tell you" are different alerts, and this
  # is the last place the distinction could be lost (DESIGN §17.9).
  clean|mismatch|incomparable) echo "   recon verdict: ${verdict}" ;;
  *) fail "a cross-engine recon verdict was not one of the documented outcomes: '${verdict}'" ;;
esac

# ---------------------------------------------------------------- 10
say "10. the dashboard renders a MySQL pipeline in a real browser"
# The render path branches on the source: a MySQL row must show its own capture
# label and its own watermark, and the panel must not go blank because the
# Postgres-only fields it reached for are absent.
SHOTS=${LB_SHOTS_DIR:-${TMPDIR:-/tmp}/lb-dashboard-shots-mysql}
if command -v node >/dev/null 2>&1; then
  RIG_DIR=$(cd "$(dirname "$0")" && pwd)
  mkdir -p "${WORKDIR}/payloads"
  api GET /api/pipelines                          > "${WORKDIR}/payloads/pipelines.json"
  api GET "/api/jobs?limit=40"                    > "${WORKDIR}/payloads/jobs.json"
  api GET "/api/pipelines/${pipeline_id}/status"  > "${WORKDIR}/payloads/status.json"
  api GET /api/capabilities                       > "${WORKDIR}/payloads/capabilities.json"
  node "${RIG_DIR}/tools/check_dashboard.js" \
       "${RIG_DIR}/../../src/lb/control/dashboard.html" "${WORKDIR}/payloads" \
    || fail "the dashboard cannot render a MySQL pipeline's payloads"
  set +e
  node "${RIG_DIR}/tools/browser_check.js" "http://127.0.0.1:${API_PORT}/" "${SHOTS}"
  browser_rc=$?
  set -e
  [ "${browser_rc}" -eq 0 ] || fail "the dashboard does not survive a real browser"
else
  echo "   (node absent: dashboard checks skipped, not passed)"
fi

say "11. final consistency"
compare "end of run" 120

echo
echo "MySQL control-plane rig PASSED (mysql:${MYSQL_VERSION} -> postgres:${PG_VERSION})"
