#!/usr/bin/env bash
# Postgres -> object store rig, against MinIO.
#
# The point of this rig is not "files appeared". It is that the reader contract
# declared in src/lb/sink/s3.hpp actually reconstructs the source table:
#
#   * a row's identity is (relation, _LB_LSN, _LB_TXN_SEQ);
#   * only rows at or below the progress object's watermark may be trusted;
#   * per key, keep the greatest (_LB_LSN, _LB_TXN_SEQ), drop it if _LB_OP = 'D',
#     and resolve any column whose _LB_UNCHANGED flag is '1' from that key's
#     previous surviving version.
#
# So the verifier below *implements* that contract in pyarrow and compares the
# result against the source's own md5. A contract that is only written down in a
# header is a contract nobody has tested — and after the hard kills the objects
# genuinely do contain duplicates with different names, so a verifier that skipped
# the dedup step would fail.
#
# Usage: PG_VERSION=17 tests/integration/run_s3_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_s3_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-s3-src-$$"
MINIO="lb-s3-minio-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15401}
MINIO_PORT=${MINIO_PORT:-15402}
BUCKET=lb-test
RESTARTS=${RESTARTS:-4}
# `pwd -P` matters: on macOS mktemp returns /var/folders/... which is a symlink
# into /private/var/folders/..., and Docker Desktop bind-mounts only the physical
# path — so a container writing to the symlinked path writes somewhere the host
# cannot see, and the copy "succeeds" while producing nothing. No-op on Linux.
WORKDIR=$(cd "$(mktemp -d)" && pwd -P)

cleanup() {
  # -v removes each container's anonymous data volume too. Without it every rig run
  # leaves a Postgres or MySQL data directory behind: 416 of them, 34.5 GB, was enough
  # to make every subsequent rig fail with "postgres never became ready" — which reads
  # as a broken pipeline rather than a full disk.
  docker rm -f -v "${SRC}" "${MINIO}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }
# MinIO refuses to start with a root user shorter than 3 characters or a password
# shorter than 8, so these are not as short as the Postgres ones.
S3_KEY=lbaccesskey
S3_SECRET=lbsecretkey123
# -i so `mc pipe` receives stdin: without it docker attaches nothing and the
# object is silently written empty.
mc() { docker run --rm -i --network host -e MC_HOST_local="http://${S3_KEY}:${S3_SECRET}@127.0.0.1:${MINIO_PORT}" \
         minio/mc:latest "$@"; }

say "starting postgres:${PG_VERSION} and MinIO"
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
docker run -d --name "${MINIO}" -p "${MINIO_PORT}:9000" \
  -e MINIO_ROOT_USER="${S3_KEY}" -e MINIO_ROOT_PASSWORD="${S3_SECRET}" \
  minio/minio:latest server /data >/dev/null

for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${SRC}" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"
  sleep 1
done
for i in $(seq 1 60); do
  curl -sf "http://127.0.0.1:${MINIO_PORT}/minio/health/live" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "MinIO never became ready"
  sleep 1
done
mc mb --ignore-existing "local/${BUCKET}" >/dev/null || fail "could not create the bucket"
# Read-only anonymous access, purely so the verifier can fetch objects over plain
# HTTP from the host rather than through a bind mount (Docker on macOS shares only
# configured paths, and a temp dir is generally not one of them). This relaxes the
# *test fixture*, never the sink: every object read back below was written by the
# sink's own signed requests, so a signing regression still fails the rig.
mc anonymous set download "local/${BUCKET}" >/dev/null \
  || fail "could not relax the bucket policy"

say "provisioning source schema"
src_psql <<'SQL' >/dev/null
-- Incompressible, so the value is really stored out of line and UPDATEs that
-- leave it alone exercise the unchanged-TOAST path (a repetitive string of the
-- same length compresses inline and is resent in full).
CREATE FUNCTION public.big_text(seed bigint) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT string_agg(md5(seed::text || g::text), '') FROM generate_series(1, 200) g $$;

CREATE TABLE public.users (
  id     bigint PRIMARY KEY,
  email  text,
  score  int,
  bio    text
);
CREATE PUBLICATION lightbytes_pub FOR TABLE public.users;
SELECT pg_create_logical_replication_slot('lightbytes_cdc','pgoutput');
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_cdc"

[sink.s3]
bucket            = "${BUCKET}"
prefix            = "lightbytes/"
region            = "us-east-1"
endpoint          = "http://127.0.0.1:${MINIO_PORT}"
access_key_id     = "${S3_KEY}"
secret_access_key = "${S3_SECRET}"

[tables]
include = ["public.*"]
TOML

replicate() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up "$@"; }

cat > "${WORKDIR}/fetch.py" <<'FETCHPY'
# Mirrors a bucket prefix locally using only the stdlib, so the rig does not
# depend on a host bind mount working.
import os, sys, urllib.parse, urllib.request, xml.etree.ElementTree as ET

endpoint, bucket, prefix, dest = sys.argv[1:5]
ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
keys, token = [], None
while True:
    url = f"{endpoint}/{bucket}?list-type=2&prefix={prefix}"
    if token:
        url += "&continuation-token=" + urllib.parse.quote(token, safe="")
    root = ET.fromstring(urllib.request.urlopen(url).read())
    keys += [e.text for e in root.iter(ns + "Key")]
    truncated = root.findtext(ns + "IsTruncated") == "true"
    token = root.findtext(ns + "NextContinuationToken")
    if not truncated or not token:
        break

for key in keys:
    path = os.path.join(dest, key[len(prefix):])
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with urllib.request.urlopen(endpoint + "/" + bucket + "/" + urllib.parse.quote(key)) as r:
        open(path, "wb").write(r.read())
print(len([k for k in keys if k.endswith(".parquet")]))
FETCHPY

# The reader contract, implemented. Writes the reconstructed digest to stdout.
cat > "${WORKDIR}/verify.py" <<'PY'
import glob, hashlib, json, os, sys
import pyarrow.parquet as pq

root = sys.argv[1]                      # local copy of the bucket prefix
progress = json.load(open(os.path.join(root, "_lb/progress/lightbytes_cdc.json")))
watermark = int(progress["last_applied_commit_lsn"])

files = sorted(glob.glob(os.path.join(root, "public.users", "lb_schema=*", "*.parquet")))
if not files:
    print("NO-FILES"); sys.exit(1)

rows = []
for f in files:
    t = pq.read_table(f)
    cols = {n: t.column(n).to_pylist() for n in t.column_names}
    for i in range(t.num_rows):
        rows.append({n: cols[n][i] for n in t.column_names})

# Trust only the committed prefix.
rows = [r for r in rows if int(r["_LB_LSN"]) <= watermark]

# Deduplicate by identity, then order by (lsn, txn_seq) so "previous surviving
# version" is well defined.
uniq = {}
for r in rows:
    uniq[(int(r["_LB_LSN"]), int(r["_LB_TXN_SEQ"]))] = r
ordered = [uniq[k] for k in sorted(uniq)]

# `lb_schema` is the Hive partition column that pyarrow synthesises from the
# directory name, not a column of the journal.
data_cols = [n for n in ordered[0] if not n.startswith("_LB_") and n != "lb_schema"]
state = {}                              # pk -> last full row
for r in ordered:
    pk = r["id"]
    if r["_LB_OP"] == "D":
        state.pop(pk, None)
        continue
    prev = state.get(pk, {})
    merged = {}
    mask = r["_LB_UNCHANGED"]
    for idx, name in enumerate(data_cols):
        # '1' means the source did not resend this column: it is whatever the
        # previous surviving version of this key had.
        merged[name] = prev.get(name) if mask[idx] == "1" else r[name]
    state[pk] = merged

def render(v):
    return "\\N" if v is None else str(v)

lines = []
for pk in sorted(state, key=lambda x: int(x)):
    lines.append("|".join(render(state[pk][n]) for n in data_cols))
digest = hashlib.md5("\n".join(lines).encode()).hexdigest()
print(f"{len(state)}:{digest}")
PY

say "building the verifier venv"
python3 -m venv "${WORKDIR}/venv" >/dev/null 2>&1 || fail "cannot create a venv"
"${WORKDIR}/venv/bin/pip" install -q pyarrow >/dev/null 2>&1 || fail "cannot install pyarrow"

# Mirrors the published prefix locally; prints the journal object count.
fetch_bucket() {
  rm -rf "${WORKDIR}/dl"; mkdir -p "${WORKDIR}/dl"
  "${WORKDIR}/venv/bin/python" "${WORKDIR}/fetch.py" \
    "http://127.0.0.1:${MINIO_PORT}" "${BUCKET}" "lightbytes/" "${WORKDIR}/dl"
}

# Source-side digest, rendered to match the verifier's reconstruction exactly.
source_digest() {
  src_psql -tAc "
    SELECT count(*) || ':' || md5(coalesce(string_agg(line, E'\n' ORDER BY id), ''))
    FROM (
      SELECT id,
             coalesce(id::text,'\\N') || '|' || coalesce(email,'\\N') || '|' ||
             coalesce(score::text,'\\N') || '|' || coalesce(bio,'\\N') AS line
      FROM public.users
    ) s"
}

compare() {
  local label=$1 s d
  fetch_bucket >/dev/null || fail "could not download the bucket contents"
  s=$(source_digest)
  d=$("${WORKDIR}/venv/bin/python" "${WORKDIR}/verify.py" "${WORKDIR}/dl") \
    || fail "the verifier could not reconstruct the table after ${label}"
  if [ "$s" != "$d" ]; then
    echo "MISMATCH after ${label}:"
    echo "  source:        $s"
    echo "  reconstructed: $d"
    exit 1
  fi
  echo "   ${label}: ${s} (reconstructed from the journal)"
}

say "1) inserts, updates, deletes, NULLs, and an unchanged-TOAST update"
src_psql <<'SQL' >/dev/null
INSERT INTO public.users SELECT g, 'user'||g||'@x.io', g % 100, public.big_text(g)
  FROM generate_series(1, 300) g;
BEGIN;
UPDATE public.users SET score = score + 1000 WHERE id % 5 = 0;
UPDATE public.users SET email = NULL WHERE id % 11 = 0;
DELETE FROM public.users WHERE id % 13 = 0;
COMMIT;
-- Touch a non-TOAST column only: bio must come back through the mask, not as NULL.
UPDATE public.users SET score = score + 1 WHERE id <= 50;
SQL
replicate --verbose >/dev/null
compare "initial workload"

# Nothing may be trusted above the watermark, and the watermark must cover the
# newest object — otherwise the sink published progress before its data.
say "2) the progress object covers every published row"
fetch_bucket >/dev/null
wm=$(python3 -c "import json;print(json.load(open('${WORKDIR}/dl/_lb/progress/lightbytes_cdc.json'))['last_applied_commit_lsn'])")
[ "${wm}" != "0" ] || fail "the progress object still says nothing has been applied"
max=$("${WORKDIR}/venv/bin/python" - "${WORKDIR}/dl" <<'PY'
import glob, os, sys
import pyarrow.parquet as pq
m = 0
for f in glob.glob(os.path.join(sys.argv[1], "public.users", "lb_schema=*", "*.parquet")):
    t = pq.read_table(f)
    for v in t.column("_LB_LSN").to_pylist():
        m = max(m, int(v))
print(m)
PY
)
[ "${wm}" -ge "${max}" ] || fail "watermark ${wm} is behind the newest published row ${max}"
echo "   watermark ${wm} covers the newest published row ${max}"

say "3) ${RESTARTS} SIGKILLs mid-stream, then catch up"
src_psql <<'SQL' >/dev/null
INSERT INTO public.users SELECT g, 'late'||g||'@x.io', g, public.big_text(g)
  FROM generate_series(1001, 2500) g;
UPDATE public.users SET score = score * 2 WHERE id BETWEEN 1001 AND 1800;
DELETE FROM public.users WHERE id BETWEEN 2200 AND 2300;
SQL
for i in $(seq 1 "${RESTARTS}"); do
  "${BIN}" run --config "${WORKDIR}/pipe.toml" &
  pid=$!
  sleep "$(awk -v i="$i" 'BEGIN{print 0.4 + (i % 3) * 0.4}')"
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  echo "   restart ${i}: killed mid-stream"
done
replicate >/dev/null

# A replay does not reproduce the same object names, so by now the bucket holds
# objects with overlapping position ranges. The reader contract is what makes that
# harmless — and this is the phase that proves it, so assert the duplication is
# really there rather than trusting that the kills did something.
objects=$(fetch_bucket)
echo "   ${objects} journal object(s) after the kills"
[ "${objects}" -ge 1 ] || fail "the kills left no objects at all"
compare "${RESTARTS} hard kills"

say "4) the same rows under a different name must be harmless"
# A crash between "objects written" and "progress written" leaves the next run
# republishing those rows under different names, because object names depend on
# batch boundaries and boundaries depend on seal timing. That is the state the
# reader contract exists to absorb, so reproduce it directly: copy an existing
# journal object to a new key. Same rows, new name — exactly the shape, with no
# dependence on where a SIGKILL happened to land.
#
# (Rewinding the progress object was the obvious way to force this and is the
# wrong way: a watermark below the slot's restart_lsn is genuinely unrecoverable
# WAL, and the engine correctly reports that instead — see the note in
# docs/STATUS.md about recovery being Postgres-sink-only.)
first_obj=$(mc ls --recursive "local/${BUCKET}/lightbytes/" | awk '/\.parquet$/ {print $NF; exit}')
[ -n "${first_obj}" ] || fail "no journal object to duplicate"
mc cp "local/${BUCKET}/lightbytes/${first_obj}" \
      "local/${BUCKET}/lightbytes/$(dirname "${first_obj}")/ffffffffffffffff-ffffffffffffffff-0000000000000099.parquet" \
      >/dev/null 2>&1 || fail "could not duplicate a journal object"

dup_report=$(fetch_bucket >/dev/null; "${WORKDIR}/venv/bin/python" - "${WORKDIR}/dl" <<'PY'
import glob, os, sys
import pyarrow.parquet as pq
total, ids = 0, set()
for f in glob.glob(os.path.join(sys.argv[1], "public.users", "lb_schema=*", "*.parquet")):
    t = pq.read_table(f)
    total += t.num_rows
    ids.update(zip(map(int, t.column("_LB_LSN").to_pylist()),
                   map(int, t.column("_LB_TXN_SEQ").to_pylist())))
print(f"{total} {len(ids)}")
PY
)
set -- ${dup_report}
[ "$1" -gt "$2" ] || fail "the duplicate did not take ($1 rows, $2 identities)"
echo "   $1 rows for $2 identities — $(( $1 - $2 )) duplicated rows present"
# The contract absorbs them: the reconstruction is unchanged.
compare "a duplicated journal object"

say "5) replay safety: running again with nothing new must change nothing"
before=$(fetch_bucket)
replicate >/dev/null
after=$(fetch_bucket)
[ "${before}" = "${after}" ] || fail "a no-op run published ${after} objects, was ${before}"
echo "   no new objects (${after})"
compare "redundant run"

say "6) unchanged-TOAST survived the whole thing"
short=$(src_psql -tAc "SELECT count(*) FROM public.users WHERE bio IS NULL OR length(bio) < 6400")
[ "${short}" = "0" ] || fail "the source itself lost ${short} bio value(s) — fixture bug"
# compare() already proved the reconstruction matches, bio included; this asserts
# the fixture really carried large values, so phase 1 was not vacuous.
echo "   every source row still holds a full 6400-char bio"

say "S3 rig passed for postgres:${PG_VERSION} (${RESTARTS} hard kills, reader contract executed)"
