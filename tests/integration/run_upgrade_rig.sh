#!/usr/bin/env bash
# Upgrade-in-place rig.
#
# Replicates with a PREVIOUS binary, then hands the same source, target and slot
# to the current one and requires it to carry on: same watermark, no re-copy, and
# `md5(source) == md5(target)` at the end.
#
# This is the only way to exercise the metadata migration against a progress table
# that was actually created by the old code. A fresh install takes the CREATE
# path, so it proves nothing about the ALTER path — and the ALTER path is the one
# every existing deployment will take exactly once.
#
# The old binary is built from a git ref, so this keeps working as the baseline
# moves. Skips (rather than fails) when the ref cannot be built, because a
# shallow clone or a dirty tree is an environment problem, not a regression.
#
# Usage: tests/integration/run_upgrade_rig.sh path/to/lightbytes [old-git-ref]
set -euo pipefail

NEW_BIN=$(cd "$(dirname "${1:?usage: run_upgrade_rig.sh <lightbytes-binary> [old-ref]}")" && pwd)/$(basename "$1")
OLD_REF=${2:-HEAD}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-upg-src-$$"
DST="lb-upg-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15391}
DST_PORT=${DST_PORT:-15392}
WORKDIR=$(mktemp -d)
REPO=$(cd "$(dirname "$0")/../.." && pwd)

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
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }

say "building the previous binary from ${OLD_REF}"
OLD_SRC="${WORKDIR}/old-src"
if ! git -C "${REPO}" worktree add --detach "${OLD_SRC}" "${OLD_REF}" >/dev/null 2>&1; then
  echo "SKIP: cannot check out '${OLD_REF}' (shallow clone or unknown ref)"
  exit 0
fi
trap 'git -C "${REPO}" worktree remove --force "${OLD_SRC}" >/dev/null 2>&1 || true; cleanup' EXIT

PG_ROOT=""
if command -v brew >/dev/null 2>&1; then PG_ROOT="-DPostgreSQL_ROOT=$(brew --prefix libpq)"; fi
if ! (cmake -S "${OLD_SRC}" -B "${OLD_SRC}/build" -DCMAKE_BUILD_TYPE=Release \
        -DLB_BUILD_TESTS=OFF ${PG_ROOT} >/dev/null 2>&1 &&
      cmake --build "${OLD_SRC}/build" -j >/dev/null 2>&1); then
  echo "SKIP: the previous revision does not build in this environment"
  exit 0
fi
OLD_BIN="${OLD_SRC}/build/lightbytes"
echo "   old: $("${OLD_BIN}" version)"
echo "   new: $("${NEW_BIN}" version)"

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
    [ "$i" = 60 ] && { echo "postgres $c never became ready"; exit 1; }
    sleep 1
  done
done

src_psql <<'SQL' >/dev/null
CREATE TABLE public.t (id bigint PRIMARY KEY, v text);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.t;
SELECT pg_create_logical_replication_slot('lightbytes_cdc','pgoutput');
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_cdc"

[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:${DST_PORT}/app"

[tables]
include = ["public.*"]
TOML

compare() {
  local s d
  s=$(src_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.t x")
  d=$(dst_psql -tAc "SELECT count(*)||':'||coalesce(md5(string_agg(x::text,'|' ORDER BY x.id)),'-') FROM public.t x")
  [ "$s" = "$d" ] || { echo "MISMATCH after $1: source=$s target=$d"; exit 1; }
  echo "   $1: ${s} (identical)"
}

say "1) the OLD binary replicates and creates the progress table"
src_psql -c "INSERT INTO public.t SELECT g, 'v'||g FROM generate_series(1,200) g;" >/dev/null
"${OLD_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare "old binary"

old_watermark=$(dst_psql -tAc "SELECT last_applied_commit_lsn::text FROM lightbytes.apply_progress")
old_cols=$(dst_psql -tAc "SELECT count(*) FROM information_schema.columns
                           WHERE table_schema='lightbytes' AND table_name='apply_progress'
                             AND column_name IN ('position_kind','last_applied_position')")
echo "   watermark under the old binary: ${old_watermark}"
# If the old revision already has the new columns there is no ALTER to exercise,
# and this rig would silently prove nothing.
if [ "${old_cols}" != "0" ]; then
  echo "SKIP: '${OLD_REF}' already has the migrated columns; nothing to upgrade from"
  exit 0
fi
echo "   pre-migration shape confirmed (no position columns)"

say "2) the NEW binary migrates in place and resumes from the same watermark"
src_psql -c "INSERT INTO public.t SELECT g, 'v'||g FROM generate_series(201,400) g;" >/dev/null
"${NEW_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare "new binary"

new_cols=$(dst_psql -tAc "SELECT count(*) FROM information_schema.columns
                           WHERE table_schema='lightbytes' AND table_name='apply_progress'
                             AND column_name IN ('position_kind','last_applied_position')")
[ "${new_cols}" = "2" ] || { echo "migration did not add both columns (got ${new_cols})"; exit 1; }
echo "   both position columns present"

# The migration backfills, so the text column must describe the same position as
# the typed one — including for the row the old binary wrote.
disagree=$(dst_psql -tAc "SELECT count(*) FROM lightbytes.apply_progress
                           WHERE last_applied_position IS DISTINCT FROM last_applied_commit_lsn::text
                              OR position_kind <> 1")
[ "${disagree}" = "0" ] || {
  echo "the migrated row disagrees with itself:"
  dst_psql -c "SELECT * FROM lightbytes.apply_progress"
  exit 1
}
echo "   backfilled position matches the typed column"

# Resuming, not restarting: the watermark must have moved forward from the old
# binary's, never back to zero (which would re-apply everything).
new_watermark=$(dst_psql -tAc "SELECT last_applied_commit_lsn::text FROM lightbytes.apply_progress")
moved=$(dst_psql -tAc "SELECT '${new_watermark}'::pg_lsn > '${old_watermark}'::pg_lsn")
[ "${moved}" = "t" ] || { echo "watermark did not advance: ${old_watermark} -> ${new_watermark}"; exit 1; }
echo "   watermark advanced ${old_watermark} -> ${new_watermark}"

say "3) a second start is a no-op: the migration does not run twice"
"${NEW_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
compare "second new-binary run"

say "upgrade rig passed for postgres:${PG_VERSION} (${OLD_REF} -> working tree)"
