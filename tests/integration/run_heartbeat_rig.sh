#!/usr/bin/env bash
# Idle-publication heartbeat rig (v0.4).
#
# The failure this guards against is the most common CDC-caused production
# outage: the published tables go quiet, the client has nothing to acknowledge,
# and the slot pins every byte of WAL the *rest* of the cluster writes until the
# source's disk fills.
#
# So the rig makes exactly that shape. `public.tracked` is published and stays
# untouched; `public.noise` is NOT published and gets tens of megabytes of churn.
# With the pipeline running, the slot must still release that WAL.
#
# Then it checks the part that is easy to get dangerously wrong. Advancing the
# destination watermark while idle also moves the replay guard — so after the
# quiet period the rig writes real rows and demands they arrive, and does it
# again across a SIGKILL. If the idle advance ever overshoots, those rows are
# silently dropped and the md5 comparison fails.
#
# Usage: PG_VERSION=17 tests/integration/run_heartbeat_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_heartbeat_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-hb-src-$$"
DST="lb-hb-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15381}
DST_PORT=${DST_PORT:-15382}
ADMIN_PORT=${ADMIN_PORT:-7681}
ADMIN_PORT_OFF=${ADMIN_PORT_OFF:-7682}
# How much unpublished WAL to write while the publication is quiet.
NOISE_BYTES=${NOISE_BYTES:-$((96 * 1024 * 1024))}
# What the slot may still be pinning afterwards. Generous: restart_lsn only moves
# when decoding passes a RUNNING_XACTS record, which the background writer logs
# every ~15s.
RETAIN_LIMIT=${RETAIN_LIMIT:-$((24 * 1024 * 1024))}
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

say "provisioning: public.tracked is published, public.noise deliberately is not"
src_psql <<'SQL'
CREATE TABLE public.tracked (id bigint PRIMARY KEY, v text);
CREATE TABLE public.noise   (id bigint PRIMARY KEY, pad text);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.tracked;
SELECT pg_create_logical_replication_slot('lightbytes_hb','pgoutput');
INSERT INTO public.tracked SELECT g, 'v-'||g FROM generate_series(1,200) g;
SQL

write_config() {  # $1 = destination path, $2 = heartbeat interval
  cat > "$1" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_hb"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"
[tables]
include = ["public.tracked"]
[heartbeat]
interval = "$2"
TOML
}
write_config "${WORKDIR}/pipe.toml" "1s"
write_config "${WORKDIR}/pipe-off.toml" "0"

catch_up() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null; }

# $2 = seconds to allow for convergence, for when a pipeline is running in the
# background rather than being driven to completion by --until-caught-up.
compare() {
  local label=$1 budget=${2:-0} s d waited=0
  while : ; do
    s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.tracked x")
    d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.tracked x")
    [ "$s" = "$d" ] && break
    if [ "${waited}" -ge "${budget}" ]; then
      fail "tracked diverged after ${label}: source=${s} target=${d}"
    fi
    waited=$((waited + 1))
    sleep 1
  done
  echo "   ${label}: ${s} (identical)"
}

watermark() {
  dst_psql -tAc "SELECT coalesce(max(last_applied_commit_lsn::text),'0/0') FROM lightbytes.apply_progress"
}
lsn_diff() { src_psql -tAc "SELECT pg_wal_lsn_diff('$1','$2')::bigint"; }
restart_lsn() {
  src_psql -tAc "SELECT coalesce(restart_lsn::text,'0/0') FROM pg_replication_slots WHERE slot_name='lightbytes_hb'"
}
metric() {  # $1 = metric name, $2 = admin port
  curl -sf "http://127.0.0.1:$2/metrics" 2>/dev/null | awk -v m="$1" '$1==m {print $2}'
}
metric_or_zero() { local v; v=$(metric "$1" "$2"); echo "${v:-0}"; }

say "1) baseline: replicate the published table"
catch_up
compare "baseline"

W0=$(watermark)
R0=$(restart_lsn)
echo "   watermark=${W0} restart_lsn=${R0}"

say "2) pipeline up, publication quiet, ${NOISE_BYTES} bytes of unpublished churn"
"${BIN}" run --config "${WORKDIR}/pipe.toml" --verbose --admin-port "${ADMIN_PORT}" \
  > "${WORKDIR}/run.log" 2>&1 &
PIPE_PID=$!
for i in $(seq 1 40); do
  curl -sf "http://127.0.0.1:${ADMIN_PORT}/healthz" >/dev/null 2>&1 && break
  [ "$i" = 40 ] && fail "admin endpoint never came up"
  sleep 0.5
done

WAL_START=$(src_psql -tAc "SELECT pg_current_wal_lsn()")
generated=0
for i in $(seq 1 40); do
  src_psql -c "INSERT INTO public.noise SELECT g, repeat('n',500) FROM generate_series(1,20000) g; DELETE FROM public.noise;" >/dev/null
  generated=$(lsn_diff "$(src_psql -tAc 'SELECT pg_current_wal_lsn()')" "${WAL_START}")
  [ "${generated}" -ge "${NOISE_BYTES}" ] && break
done
[ "${generated}" -ge "${NOISE_BYTES}" ] || fail "only generated ${generated} bytes of WAL noise"
echo "   generated ${generated} bytes of WAL, none of it published"

# The published table has not changed, so nothing was replicated. restart_lsn can
# only move to a point decoding can restart from, which means it waits for a
# RUNNING_XACTS record — the background writer logs one every ~15s, and only when
# WAL has been written since the last. Acknowledging promptly is necessary but
# not sufficient, hence the wait.
say "3) waiting for the slot to release WAL it never needed"
released=0
for i in $(seq 1 40); do
  sleep 1
  retained=$(lsn_diff "$(src_psql -tAc 'SELECT pg_current_wal_lsn()')" "$(restart_lsn)")
  if [ "${retained}" -lt "${RETAIN_LIMIT}" ]; then released=1; break; fi
done
[ "${released}" = 1 ] || fail "slot still pinning ${retained} bytes after ${generated} bytes of unpublished WAL"
echo "   retained ${retained} bytes (limit ${RETAIN_LIMIT})"

R1=$(restart_lsn)
[ "$(lsn_diff "${R1}" "${R0}")" -gt 0 ] || fail "restart_lsn did not advance (${R0} -> ${R1})"
echo "   restart_lsn advanced ${R0} -> ${R1}"

say "4) the destination watermark moved too, with no rows to carry it"
W1=""
for i in $(seq 1 30); do
  W1=$(watermark)
  [ "$(lsn_diff "${W1}" "${W0}")" -gt 0 ] && break
  sleep 1
done
[ "$(lsn_diff "${W1}" "${W0}")" -gt 0 ] || fail "watermark frozen at ${W0} through an idle period"
echo "   watermark advanced ${W0} -> ${W1}"

say "5) the heartbeat is the thing doing it"
emitted=$(metric_or_zero lb_heartbeat_emitted_total "${ADMIN_PORT}")
roundtrips=$(metric_or_zero lb_heartbeat_roundtrips_total "${ADMIN_PORT}")
failures=$(metric_or_zero lb_heartbeat_failures_total "${ADMIN_PORT}")
enabled=$(metric_or_zero lb_heartbeat_enabled "${ADMIN_PORT}")
echo "   emitted=${emitted} roundtrips=${roundtrips} failures=${failures} enabled=${enabled}"
[ "${enabled}" = 1 ] || fail "heartbeat reported itself disabled"
[ "${emitted}" -gt 0 ] || fail "no heartbeat was emitted"
# The round trip is what proves decode is live all the way back to us, and it is
# the assertion that pins down pgoutput's per-version message behaviour.
[ "${roundtrips}" -gt 0 ] || fail "heartbeat never round-tripped: emitted ${emitted}, saw 0 back"
[ "${failures}" = 0 ] || fail "${failures} heartbeat failure(s) against a healthy source"

say "6) real changes after the idle period must NOT be swallowed by the replay guard"
src_psql <<'SQL'
INSERT INTO public.tracked SELECT g, 'after-idle-'||g FROM generate_series(201,400) g;
UPDATE public.tracked SET v = 'touched' WHERE id <= 50;
DELETE FROM public.tracked WHERE id BETWEEN 60 AND 70;
SQL
arrived=0
for i in $(seq 1 60); do
  got=$(dst_psql -tAc "SELECT count(*) FROM public.tracked WHERE v LIKE 'after-idle-%'")
  if [ "${got}" = "200" ]; then arrived=1; break; fi
  sleep 1
done
[ "${arrived}" = 1 ] || fail "rows written after the idle advance never arrived (${got}/200)"
compare "post-idle workload" 30

say "7) SIGKILL, then restart from the idle-advanced watermark"
kill -9 "${PIPE_PID}" 2>/dev/null || true
wait "${PIPE_PID}" 2>/dev/null || true
PIPE_PID=""
src_psql <<'SQL'
INSERT INTO public.tracked SELECT g, 'after-kill-'||g FROM generate_series(401,500) g;
UPDATE public.tracked SET v = 'touched-again' WHERE id BETWEEN 100 AND 150;
SQL
catch_up
compare "restart after SIGKILL"

say "8) heartbeat.interval = 0 really does turn it off"
"${BIN}" run --config "${WORKDIR}/pipe-off.toml" --admin-port "${ADMIN_PORT_OFF}" \
  > "${WORKDIR}/run-off.log" 2>&1 &
PIPE_PID=$!
for i in $(seq 1 40); do
  curl -sf "http://127.0.0.1:${ADMIN_PORT_OFF}/healthz" >/dev/null 2>&1 && break
  [ "$i" = 40 ] && fail "admin endpoint never came up for the disabled run"
  sleep 0.5
done
sleep 5
off_emitted=$(metric_or_zero lb_heartbeat_emitted_total "${ADMIN_PORT_OFF}")
off_enabled=$(metric_or_zero lb_heartbeat_enabled "${ADMIN_PORT_OFF}")
[ "${off_emitted}" = 0 ] || fail "heartbeat emitted ${off_emitted} record(s) while disabled"
[ "${off_enabled}" = 0 ] || fail "lb_heartbeat_enabled is ${off_enabled} while disabled"
echo "   emitted=${off_emitted} enabled=${off_enabled}"
kill -TERM "${PIPE_PID}" 2>/dev/null || true
wait "${PIPE_PID}" 2>/dev/null || true
PIPE_PID=""
compare "final"

say "heartbeat rig passed for postgres:${PG_VERSION}"
