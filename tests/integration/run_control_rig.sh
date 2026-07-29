#!/usr/bin/env bash
# Control-plane rig (DESIGN §18).
#
# What this exists to prove is not "the HTTP endpoints answer" — the unit tests
# cover routing without a socket. It is the part only a real process tree can
# show: that `serve` supervising a real pipeline gets the *outcomes* right.
#
#   - a job started over the API replicates real rows, and md5 matches;
#   - killing the JOB does not take `serve` with it, and the death is recorded
#     as a signal rather than invented as an exit code;
#   - killing SERVE leaves the pipeline alone, and a restarted `serve` re-adopts
#     the process that is genuinely still its own;
#   - a stop request is honoured by SIGTERM, and the pipeline resumes with no
#     loss and no duplication — which is invariant 5 seen from the outside;
#   - the "one `run` per pipeline" guard refuses by name rather than letting two
#     streams fight over the slot;
#   - a recon job's exit code survives as a distinct verdict;
#   - a non-loopback bind with no token is refused before a socket exists;
#   - and the dashboard, in a real browser, against this very server: layout,
#     dark mode, a click path, and what it asks the network for (phase 12b).
#
# Every phase is written to fail rather than pass vacuously: the kill phases
# assert the thing was actually running first, and the adoption phase asserts
# the pid survived before claiming it was adopted.
#
# Usage: PG_VERSION=17 tests/integration/run_control_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_control_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-ctl-src-$$"
DST="lb-ctl-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15391}
DST_PORT=${DST_PORT:-15392}
API_PORT=${API_PORT:-7691}
WORKDIR=$(mktemp -d)
SERVE_PID=""

cleanup() {
  [ -n "${SERVE_PID}" ] && kill -9 "${SERVE_PID}" 2>/dev/null || true
  # Any pipeline `serve` left running is ours to clean up: it is deliberately
  # NOT killed on shutdown, which is the behaviour phase 5 depends on.
  pkill -9 -f "lightbytes run --config ${WORKDIR}" 2>/dev/null || true
  # -v removes each container's anonymous data volume too. Without it every rig
  # run leaves a Postgres data directory behind: 416 of them, 34.5 GB, was
  # enough to make every subsequent rig fail with "postgres never became ready"
  # — which reads as a broken pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say()  { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; [ -f "${WORKDIR}/serve.log" ] && tail -40 "${WORKDIR}/serve.log"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }

api() {  # method path [body]
  local method=$1 path=$2 body=${3:-}
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H 'Content-Type: application/json' -d "$body" \
         "http://127.0.0.1:${API_PORT}${path}"
  else
    curl -sS -X "$method" "http://127.0.0.1:${API_PORT}${path}"
  fi
}
api_status() {  # method path -> HTTP status only
  curl -sS -o /dev/null -w '%{http_code}' -X "$1" "http://127.0.0.1:${API_PORT}$2"
}
# Reads one field out of a JSON object. Python rather than a regex: the payload
# is JSON, and a regex that "usually works" on JSON is how a rig starts passing
# for the wrong reason.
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
    s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.items x")
    d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.items x")
    [ "$s" = "$d" ] && { echo "   ${label}: ${s}"; return 0; }
    [ "${waited}" -ge "${budget}" ] && fail "diverged after ${label}: source=${s} target=${d}"
    waited=$((waited + 1)); sleep 1
  done
}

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
    [ "$i" = 60 ] && fail "postgres $c never became ready"
    sleep 1
  done
done

src_psql <<'SQL'
CREATE TABLE public.items (id bigint PRIMARY KEY, v text);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.items;
INSERT INTO public.items SELECT g, 'v-'||g FROM generate_series(1,500) g;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_ctl"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"
[tables]
include = ["public.items"]
TOML

# The slot is created by `snapshot` along with the exported consistent point,
# not beforehand: pre-creating it makes a consistent export impossible and
# `snapshot` refuses, correctly.
"${BIN}" snapshot --config "${WORKDIR}/pipe.toml" >/dev/null || fail "initial snapshot failed"

# ---------------------------------------------------------------- 1
say "1. serve starts; /healthz and /metrics answer exactly as before"
start_serve
[ "$(curl -s "http://127.0.0.1:${API_PORT}/healthz")" = "ok" ] || fail "/healthz changed"
metrics_type=$(curl -sS -o /dev/null -w '%{content_type}' "http://127.0.0.1:${API_PORT}/metrics")
case "${metrics_type}" in
  *"version=0.0.4"*) ;;
  # A shipped Prometheus contract: the exposition content type is part of it.
  *) fail "/metrics content type changed to '${metrics_type}'" ;;
esac
[ "$(api_status GET /nope)" = "404" ] || fail "unknown path should be 404"

# ---------------------------------------------------------------- 2
say "2. register a pipeline over the API and start a run job; rows arrive"
pipeline_id=$(api POST /api/pipelines \
  "{\"name\":\"ctl\",\"config_path\":\"${WORKDIR}/pipe.toml\"}" | jget id)
[ -n "${pipeline_id}" ] || fail "pipeline was not registered"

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

src_psql -c "INSERT INTO public.items SELECT g, 'cdc-'||g FROM generate_series(501,900) g" >/dev/null
compare "rows written through a job started over the API" 60

# ---------------------------------------------------------------- 3
say "3. the one-run-per-pipeline guard refuses a second stream by name"
second=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}')
grep -q "already has a running" <<<"${second}" \
  || fail "a second run was not refused: ${second}"
# A different verb is still allowed: only the streaming one is exclusive.
check_job=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"check"}' | jget id)
[ -n "${check_job}" ] || fail "check should still be allowed alongside run"

# ---------------------------------------------------------------- 4
say "4. SIGKILL the JOB: serve survives, records a signal, and the pipeline resumes"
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
# 128+9 is a shell convention, not something waitpid said. A job record that
# carries one is claiming an exit code that never existed.
code=$(api GET "/api/jobs/${job_id}" | jget exit_code)
[ -z "${code}" ] || fail "a signalled job must have no exit code, got '${code}'"
kill -0 "${SERVE_PID}" 2>/dev/null || fail "serve died with its job — the whole point of subprocesses"

src_psql -c "INSERT INTO public.items SELECT g, 'after-kill-'||g FROM generate_series(901,1200) g" >/dev/null
job2=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
[ -n "${job2}" ] || fail "could not restart the pipeline after the kill"
compare "restart after the job was killed" 60

# ---------------------------------------------------------------- 5
say "5. SIGKILL SERVE: the pipeline keeps running, and a new serve re-adopts it"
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
kill -0 "${job2_pid}" 2>/dev/null \
  || fail "the pipeline died with serve; there is nothing to adopt"

start_serve
grep -q "re-adopted 1 still running" "${WORKDIR}/serve.log" \
  || fail "serve did not report re-adopting the surviving pipeline"
state=$(api GET "/api/jobs/${job2}" | jget state)
[ "${state}" = "running" ] || fail "adopted job reported '${state}', expected running"

src_psql -c "INSERT INTO public.items SELECT g, 'adopted-'||g FROM generate_series(1201,1500) g" >/dev/null
compare "replication continued across a serve restart" 60

# ---------------------------------------------------------------- 6
say "6. an adopted job can still be stopped, and it stops"
api POST "/api/jobs/${job2}/stop" '{}' >/dev/null
for i in $(seq 1 80); do
  state=$(api GET "/api/jobs/${job2}" | jget state)
  [ "${state}" != "running" ] && break
  sleep 0.5
done
[ "${state}" != "running" ] || fail "stop did not end the adopted job"
kill -0 "${job2_pid}" 2>/dev/null && fail "stop reported success but the process is alive"

# ---------------------------------------------------------------- 7
say "7. a clean stop uses SIGTERM, and the pipeline resumes with no loss or duplication"
job3=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
job3_pid=""
for i in $(seq 1 60); do
  job3_pid=$(api GET "/api/jobs/${job3}" | jget pid)
  [ -n "${job3_pid}" ] && [ "${job3_pid}" != "0" ] && break
  sleep 0.5
done
[ -n "${job3_pid}" ] && [ "${job3_pid}" != "0" ] || fail "third run job never reported a pid"
src_psql -c "INSERT INTO public.items SELECT g, 'before-stop-'||g FROM generate_series(1501,1700) g" >/dev/null
compare "before the clean stop" 60

api POST "/api/jobs/${job3}/stop" '{}' >/dev/null
for i in $(seq 1 80); do
  state=$(api GET "/api/jobs/${job3}" | jget state)
  [ "${state}" != "running" ] && break
  sleep 0.5
done
[ "${state}" != "running" ] || fail "clean stop never completed"
stopped=$(api GET "/api/jobs/${job3}" | jget stop_requested)
[ "${stopped}" = "True" ] || [ "${stopped}" = "true" ] || fail "stop was not recorded on the job"
sig3=$(api GET "/api/jobs/${job3}" | jget term_signal)
# It complied with SIGTERM, so the SIGKILL escalation must never have fired.
[ "${sig3}" != "9" ] || fail "clean stop escalated to SIGKILL; the job did not shut down cleanly"

src_psql -c "INSERT INTO public.items SELECT g, 'after-stop-'||g FROM generate_series(1701,2000) g" >/dev/null
job4=$(api POST "/api/pipelines/${pipeline_id}/jobs" '{"verb":"run"}' | jget id)
[ -n "${job4}" ] || fail "could not restart after a clean stop"
compare "restart after a clean stop" 60

# ---------------------------------------------------------------- 8
say "8. job output is captured, and status is read live from the destination"
lines=$(api GET "/api/jobs/${check_job}/log" \
  | python3 -c 'import json,sys;print(len(json.load(sys.stdin)["lines"]))')
[ "${lines}" -gt 0 ] || fail "the check job captured no output at all"
api GET "/api/jobs/${check_job}/log" | grep -q "config parses" \
  || fail "check job output does not look like check output"

status=$(api GET "/api/pipelines/${pipeline_id}/status")
grep -q '"slot_exists":true' <<<"${status}" || fail "status did not report the slot: ${status}"
grep -q '"sink_reachable":true' <<<"${status}" || fail "status did not reach the sink"
wm=$(echo "${status}" | jget sink_watermark)
[ -n "${wm}" ] && [ "${wm}" != "0/0" ] || fail "status reported no watermark: ${wm}"

# ---------------------------------------------------------------- 9
say "9. a recon job runs and its verdict is recorded distinctly from a failure"
recon_job=$(api POST "/api/pipelines/${pipeline_id}/jobs" \
  '{"verb":"recon","args":{"mode":"schema","table":"public.items"}}' | jget id)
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
  clean|mismatch|incomparable|failed)
    echo "   recon verdict: ${verdict}" ;;
  # "found differences" and "could not tell you" are different alerts, and this
  # is the last place the distinction could be lost (DESIGN §17.9).
  *) fail "recon verdict was not one of the documented outcomes: '${verdict}'" ;;
esac

# ---------------------------------------------------------------- 10
say "10. exposure: a public bind with no token is refused before a socket exists"
set +e
out=$("${BIN}" serve --state "${WORKDIR}/other.db" --port $((API_PORT + 1)) \
      --listen 0.0.0.0 2>&1)
rc=$?
set -e
[ "${rc}" -ne 0 ] || fail "serve bound 0.0.0.0 with no token"
grep -q "without a token" <<<"${out}" || fail "refusal did not explain itself: ${out}"

say "11. with a token, /api needs it and /healthz does not"
"${BIN}" serve --state "${WORKDIR}/tok.db" --port $((API_PORT + 2)) --token secret123 \
  > "${WORKDIR}/tok.log" 2>&1 &
TOK_PID=$!
for i in $(seq 1 60); do
  curl -sf "http://127.0.0.1:$((API_PORT + 2))/healthz" >/dev/null 2>&1 && break
  sleep 0.25
done
base="http://127.0.0.1:$((API_PORT + 2))"
[ "$(curl -sS -o /dev/null -w '%{http_code}' "${base}/healthz")" = "200" ] \
  || fail "healthz should never need a token"
[ "$(curl -sS -o /dev/null -w '%{http_code}' "${base}/api/jobs")" = "401" ] \
  || fail "/api without a token should be 401"
[ "$(curl -sS -o /dev/null -w '%{http_code}' -H 'X-LightBytes-Token: wrong' "${base}/api/jobs")" = "401" ] \
  || fail "/api with the wrong token should be 401"
[ "$(curl -sS -o /dev/null -w '%{http_code}' -H 'X-LightBytes-Token: secret123' "${base}/api/jobs")" = "200" ] \
  || fail "/api with the right token should be 200"
kill -9 "${TOK_PID}" 2>/dev/null || true

say "12. the dashboard is served from inside the binary"
# The HTTP status and size are captured alongside the body, because this check failed once in
# CI with nothing to go on — "the dashboard was not served" and no statement of what WAS. The
# cause is still not established: 680 requests against a live `serve`, sequential and 12-way
# concurrent, could not produce a short or empty body. So the evidence is collected up front
# rather than guessed at after the next occurrence.
page_status=$(curl -sS -o "${WORKDIR}/dash.html" -w '%{http_code}' \
              "http://127.0.0.1:${API_PORT}/") || fail "curl could not reach the dashboard"
page=$(cat "${WORKDIR}/dash.html")
grep -q "<title>lightbytes</title>" <<<"${page}" \
  || fail "the dashboard was not served: HTTP ${page_status}, ${#page} bytes, starts: $(head -c 200 <<<"${page}")"
# No CDN, no npm: a page that fetches anything at load contradicts the
# single-binary point, and would be blank on an air-gapped host.
grep -Eq 'src="https?://|href="https?://' <<<"${page}" \
  && fail "the dashboard references an external resource"

# And its render path is exercised against the payloads this very server just
# produced. Skipped rather than failed without node — CI has none — but when node
# is there this is the difference between "the page was served" and "the page can
# display what the API actually returns".
if command -v node >/dev/null 2>&1; then
  mkdir -p "${WORKDIR}/payloads"
  api GET /api/pipelines                          > "${WORKDIR}/payloads/pipelines.json"
  api GET "/api/jobs?limit=40"                    > "${WORKDIR}/payloads/jobs.json"
  api GET "/api/pipelines/${pipeline_id}/status"  > "${WORKDIR}/payloads/status.json"
  api GET /api/capabilities                       > "${WORKDIR}/payloads/capabilities.json"
  RIG_DIR=$(cd "$(dirname "$0")" && pwd)
  node "${RIG_DIR}/tools/check_dashboard.js" \
       "${RIG_DIR}/../../src/lb/control/dashboard.html" "${WORKDIR}/payloads" \
    || fail "the dashboard cannot render this server's own payloads"
else
  echo "   (node absent: render check skipped, not passed)"
fi

say "12b. the dashboard in a real browser"
# What the node check above cannot see: whether the CSS applied, whether the
# dark-mode block ever matches, whether a button is reachable, whether clicking
# it does what its label says, and whether the page asks the network for
# anything. Three bugs came out of the first run of this — a `.hidden` utility
# that lost on specificity so the recon form showed both modes at once, a grid
# item that pushed the page wider than the viewport, and a favicon 404 on every
# load. None of them threw, so none of them were visible to a DOM-level check.
#
# Screenshots land outside WORKDIR on purpose: they are for a human to look at,
# and the trap removes WORKDIR.
SHOTS=${LB_SHOTS_DIR:-${TMPDIR:-/tmp}/lb-dashboard-shots}
if command -v node >/dev/null 2>&1; then
  RIG_DIR=$(cd "$(dirname "$0")" && pwd)
  set +e
  node "${RIG_DIR}/tools/browser_check.js" "http://127.0.0.1:${API_PORT}/" "${SHOTS}"
  browser_rc=$?
  set -e
  [ "${browser_rc}" -eq 0 ] || fail "the dashboard does not survive a real browser"
  echo "   screenshots kept in ${SHOTS}"
else
  echo "   (node absent: browser check skipped, not passed)"
fi

say "13. final consistency"
compare "end of run" 60

echo
echo "control-plane rig PASSED (PG ${PG_VERSION})"
