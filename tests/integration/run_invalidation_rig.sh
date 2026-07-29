#!/usr/bin/env bash
# Slot-invalidation recovery rig (v0.4).
#
# The one CDC failure with no incremental way out: Postgres removed WAL the
# pipeline still needed, so the destination is correct as of some LSN that can
# never be streamed from again. DESIGN §6.3 says that triggers the re-snapshot
# state machine, not an error message.
#
# This rig invalidates a slot for real — max_slot_wal_keep_size, a pile of WAL
# and a checkpoint, then waits for Postgres itself to say wal_status = 'lost' —
# and asserts the pipeline recovers on its next start. The changes made while the
# slot was dead are the interesting part: inserts must appear, and deletes must
# actually be gone, which only holds if the rebuild is a rebuild rather than a
# merge over stale rows.
#
# It also checks the other half of the contract: with on_slot_invalidation =
# "fail", the same situation exits 13 and says what to run.
#
# Usage: PG_VERSION=17 tests/integration/run_invalidation_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_invalidation_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-inv-src-$$"
DST="lb-inv-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15401}
DST_PORT=${DST_PORT:-15402}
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
fail() { echo "FAIL: $*"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -q -v ON_ERROR_STOP=1 "$@"; }

say "starting source + target postgres:${PG_VERSION}"
# max_slot_wal_keep_size is what lets Postgres invalidate a lagging slot at all;
# it is deliberately tiny here so a modest amount of WAL is enough.
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 \
  -c max_slot_wal_keep_size=2MB -c wal_keep_size=0 -c max_wal_size=48MB >/dev/null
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
CREATE TABLE public.accounts (id bigint PRIMARY KEY, name text, balance numeric(12,2));
CREATE TABLE public.ledger   (id bigint PRIMARY KEY, account_id bigint, amount numeric(12,2));
CREATE PUBLICATION lightbytes_pub FOR TABLE public.accounts, public.ledger;
SELECT pg_create_logical_replication_slot('lightbytes_inv','pgoutput');
INSERT INTO public.accounts SELECT g, 'acct-'||g, g * 10 FROM generate_series(1,1000) g;
INSERT INTO public.ledger   SELECT g, (g % 1000) + 1, g * 1.5 FROM generate_series(1,2000) g;
SQL

write_config() {  # $1 = path, $2 = on_slot_invalidation
  cat > "$1" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_inv"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"
[tables]
include = ["public.*"]
[heartbeat]
interval = "0"
[recovery]
on_slot_invalidation = "$2"
TOML
}
write_config "${WORKDIR}/pipe.toml" resnapshot
write_config "${WORKDIR}/fail.toml" fail

compare() {  # $1 = label, $2 = table
  local s d
  s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.$2 x")
  d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.$2 x")
  [ "$s" = "$d" ] || fail "$2 diverged after $1: source=${s} target=${d}"
  echo "   $2 after $1: ${s} (identical)"
}

say "1) baseline replication"
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare baseline accounts
compare baseline ledger
watermark_before=$(dst_psql -tAc "SELECT last_applied_commit_lsn FROM lightbytes.apply_progress WHERE pipeline_id='lightbytes_inv'")
echo "   destination watermark ${watermark_before}"

# `status` and `doctor` read pg_replication_slots, whose invalidation-reason
# column moved between versions — and asking for the wrong one errors outright
# rather than degrading. No rig ran either command until now, which is exactly
# why both were broken on PG16.
rc=0; st=$("${BIN}" status --config "${WORKDIR}/pipe.toml" 2>&1) || rc=$?
[ "${rc}" = "0" ] || fail "status failed on a healthy pipeline (exit ${rc}): ${st}"
echo "${st}" | grep -q "wal_status=reserved" || fail "status did not report the slot: ${st}"
rc=0; doc=$("${BIN}" doctor --config "${WORKDIR}/pipe.toml" 2>&1) || rc=$?
[ "${rc}" = "0" ] || fail "doctor failed on a healthy pipeline (exit ${rc}): ${doc}"
echo "   status and doctor both work here"

say "2) pipeline is down; change the data, then bury the slot in WAL"
# These changes can only reach the destination through a rebuild: the WAL that
# carries them is exactly what is about to be thrown away.
src_psql <<'SQL'
INSERT INTO public.accounts SELECT g, 'while-dead-'||g, g FROM generate_series(5000,5400) g;
UPDATE public.accounts SET balance = -99 WHERE id BETWEEN 1 AND 200;
DELETE FROM public.accounts WHERE id BETWEEN 300 AND 500;
DELETE FROM public.ledger WHERE id % 3 = 0;
INSERT INTO public.ledger SELECT g, 1, g FROM generate_series(9000,9500) g;
SQL

lost=0
for i in $(seq 1 40); do
  src_psql -c "CREATE TABLE IF NOT EXISTS public.filler (id bigserial PRIMARY KEY, pad text);
               INSERT INTO public.filler SELECT g, repeat('w',600) FROM generate_series(1,20000) g;
               TRUNCATE public.filler;" >/dev/null
  src_psql -c "CHECKPOINT;" >/dev/null
  status=$(src_psql -tAc "SELECT wal_status FROM pg_replication_slots WHERE slot_name='lightbytes_inv'")
  if [ "${status}" = "lost" ]; then lost=1; break; fi
done
[ "${lost}" = 1 ] || fail "could not get Postgres to invalidate the slot (wal_status=${status}) — this rig would prove nothing"
echo "   Postgres invalidated the slot: wal_status=lost after ${i} round(s)"

say "3) doctor calls the invalidation critical and exits 13"
rc=0; doc=$("${BIN}" doctor --config "${WORKDIR}/pipe.toml" 2>&1) || rc=$?
[ "${rc}" = "13" ] || fail "doctor should exit 13 on an invalidated slot, got ${rc}: ${doc}"
echo "${doc}" | grep -q "invalidated" || fail "doctor did not mention the invalidation: ${doc}"
rc=0; "${BIN}" status --config "${WORKDIR}/pipe.toml" >/dev/null 2>&1 || rc=$?
[ "${rc}" = "0" ] || fail "status failed against an invalidated slot (exit ${rc})"
echo "   doctor: exit 13 and names it; status still reports"

say "4) on_slot_invalidation = \"fail\" refuses, with the remediation"
rc=0
out=$("${BIN}" run --config "${WORKDIR}/fail.toml" --until-caught-up 2>&1) || rc=$?
[ "${rc}" = "13" ] || fail "expected exit 13 (slot), got ${rc}: ${out}"
echo "${out}" | grep -q "resync --table" || fail "the refusal does not say what to run: ${out}"
echo "   exit 13 and a remediation"
# And it must not have touched anything on the way out.
still=$(dst_psql -tAc "SELECT last_applied_commit_lsn FROM lightbytes.apply_progress WHERE pipeline_id='lightbytes_inv'")
[ "${still}" = "${watermark_before}" ] || fail "the refusing run moved the watermark from ${watermark_before} to ${still}"
echo "   watermark untouched"

say "5) on_slot_invalidation = \"resnapshot\" rebuilds and carries on"
out=$("${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up --verbose 2>&1) || {
  echo "${out}"; fail "recovering run exited non-zero"
}
echo "${out}" | grep -E "slot invalidated|recovered:" | sed 's/^/   | /'
echo "${out}" | grep -q "recovered: 2 table" || fail "expected both tables rebuilt: ${out}"
compare recovery accounts
compare recovery ledger

say "6) the changes made while the slot was dead really are there"
inserted=$(dst_psql -tAc "SELECT count(*) FROM public.accounts WHERE name LIKE 'while-dead-%'")
[ "${inserted}" = "401" ] || fail "inserts made during the outage are missing (${inserted}/401)"
# A rebuild has to lose these rows, not merge over them — the clearest way to
# tell a genuine re-copy from an upsert that kept stale rows around.
deleted=$(dst_psql -tAc "SELECT count(*) FROM public.accounts WHERE id BETWEEN 300 AND 500")
[ "${deleted}" = "0" ] || fail "${deleted} row(s) deleted during the outage survived the rebuild"
updated=$(dst_psql -tAc "SELECT count(*) FROM public.accounts WHERE balance = -99")
[ "${updated}" = "200" ] || fail "updates made during the outage are missing (${updated}/200)"
echo "   401 inserts present, 201 deletes gone, 200 updates applied"

say "7) the previous copies were kept, not destroyed"
kept=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                      WHERE n.nspname='lightbytes' AND c.relname LIKE 'rs_old_%' AND c.relkind='r'")
[ "${kept}" = "2" ] || fail "expected 2 kept copies (invariant 6), found ${kept}"
echo "   ${kept} previous copies kept in the lightbytes schema"

say "8) the slot is healthy again and normal CDC continues"
status=$(src_psql -tAc "SELECT wal_status FROM pg_replication_slots WHERE slot_name='lightbytes_inv'")
[ "${status}" = "reserved" ] || fail "slot is ${status}, expected reserved"
leaked=$(src_psql -tAc "SELECT count(*) FROM pg_replication_slots WHERE slot_name='lightbytes_inv_rs'")
[ "${leaked}" = "0" ] || fail "the recovery left its resync slot behind"
src_psql <<'SQL'
INSERT INTO public.accounts SELECT g, 'after-recovery-'||g, g FROM generate_series(7000,7100) g;
UPDATE public.ledger SET amount = amount + 1 WHERE id < 50;
DELETE FROM public.accounts WHERE id BETWEEN 600 AND 650;
SQL
"${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare "post-recovery workload" accounts
compare "post-recovery workload" ledger

say "9) a further run is a plain no-op, not another rebuild"
out=$("${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up --verbose 2>&1)
echo "${out}" | grep -q "slot invalidated" && fail "the pipeline recovered a second time from a healthy slot"
kept_after=$(dst_psql -tAc "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                            WHERE n.nspname='lightbytes' AND c.relname LIKE 'rs_old_%' AND c.relkind='r'")
[ "${kept_after}" = "2" ] || fail "a healthy run rebuilt anyway (kept copies went ${kept} -> ${kept_after})"
compare "redundant run" accounts
echo "   no rebuild, no new copies"

say "10) doctor is clean again"
rc=0; doc=$("${BIN}" doctor --config "${WORKDIR}/pipe.toml" 2>&1) || rc=$?
[ "${rc}" = "0" ] || fail "doctor still critical after recovery (exit ${rc}): ${doc}"
echo "${doc}" | grep -q "invalidated" && fail "doctor still reports an invalidation: ${doc}"
echo "   doctor: exit 0, no invalidation"

say "invalidation recovery rig passed for postgres:${PG_VERSION}"
