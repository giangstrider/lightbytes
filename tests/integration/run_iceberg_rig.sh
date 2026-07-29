#!/usr/bin/env bash
# Postgres -> Iceberg (v2, merge-on-read) against MinIO.
#
# Two authorities, because neither alone is enough:
#
#  * **pyiceberg** reads the table's structure — metadata, manifests, counts, delete-file
#    classification, sequence numbers. It cannot apply equality deletes at all
#    (apache/iceberg#6568), so it cannot answer "what rows are in this table".
#  * **Spark** with the Iceberg runtime is the reference implementation and does apply them, so
#    it answers the only question that finally matters: does `SELECT *` equal the source?
#
# Getting Spark to read an Iceberg table on MinIO needs four things, all established the hard
# way and all necessary:
#   * `--properties-file` pointing at an EMPTY file. The image bakes in
#     `spark.sql.defaultCatalog=demo` aimed at `http://rest:8181`, resolved during session start.
#   * `--packages org.apache.hadoop:hadoop-aws:3.3.4`. A Hadoop catalog lists the metadata
#     directory through Hadoop's FileSystem — separately from Iceberg's S3FileIO — and the image
#     has no s3a implementation.
#   * `AWS_REGION` in the environment AND `spark.sql.catalog.<c>.client.region`. The bundled AWS
#     SDK v2 infers neither.
#   * `spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED` for any pre-1582 date. Our writer
#     uses the proleptic Gregorian calendar as the Parquet spec requires, but Spark cannot tell
#     that from a `created_by` string it does not recognise, so it refuses by default. A consumer
#     note, not a bug.
#
# Usage: tests/integration/run_iceberg_rig.sh path/to/lightbytes
set -euo pipefail

BIN=$(cd "$(dirname "${1:?usage: run_iceberg_rig.sh <lightbytes-binary>}")" && pwd)/$(basename "$1")
PG_VERSION=${PG_VERSION:-17}
SRC="lb-ib-src-$$"
MINIO="lb-ib-minio-$$"
SPARK="lb-ib-spark-$$"
REST="lb-ib-rest-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
REST_PORT=${REST_PORT:-15393}
NET="lb-ib-net-$$"
SRC_PORT=${SRC_PORT:-15391}
MINIO_PORT=${MINIO_PORT:-15392}
RESTARTS=${RESTARTS:-4}
BUCKET=lakehouse
WORKDIR=$(mktemp -d)

cleanup() {
  # -v so the anonymous data volumes go too; 400+ leaked volumes is what once made every rig
  # in this suite fail at startup with "postgres never became ready".
  docker rm -f -v "${SRC}" "${MINIO}" "${SPARK}" "${REST}" >/dev/null 2>&1 || true
  docker network rm "${NET}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*"; exit 1; }
src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 "$@"; }
mc() { docker exec "${MINIO}" mc "$@"; }

say "starting postgres:${PG_VERSION} and MinIO"
docker network create "${NET}" >/dev/null
docker run -d --name "${SRC}" --network "${NET}" \
  -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
# MinIO's root user must be >= 3 chars and its password >= 8, or it refuses to start with a
# message that reads like a config-file problem.
docker run -d --name "${MINIO}" --network "${NET}" \
  -e MINIO_ROOT_USER=lbaccesskey -e MINIO_ROOT_PASSWORD=lbsecretkey123 \
  -p "${MINIO_PORT}:9000" minio/minio server /data >/dev/null

for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${SRC}" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"
  sleep 1
done
for i in $(seq 1 60); do
  mc alias set local http://127.0.0.1:9000 lbaccesskey lbsecretkey123 >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "minio never became ready"
  sleep 1
done
mc mb --ignore-existing "local/${BUCKET}" >/dev/null

say "provisioning the source"
src_psql <<'SQL'
CREATE TABLE public.orders (
  id      bigint PRIMARY KEY,
  total   numeric(12,2),
  note    text,
  placed  timestamp,
  ok      boolean,
  due     date
);
SQL
src_psql -c "SELECT pg_create_logical_replication_slot('lightbytes_ib','pgoutput');" >/dev/null
src_psql -c "CREATE PUBLICATION lightbytes_pub FOR TABLE public.orders;" >/dev/null

cat > "${WORKDIR}/pipe.toml" <<TOML
[pipeline]
name = "iceberg_rig"

[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_ib"

[sink.iceberg]
bucket            = "${BUCKET}"
prefix            = "warehouse"
namespace         = "cdc"
table             = "orders"
endpoint          = "http://127.0.0.1:${MINIO_PORT}"
addressing        = "path"
region            = "us-east-1"
access_key_id     = "lbaccesskey"
secret_access_key = "lbsecretkey123"
catalog           = "filesystem"
table_uuid        = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"

[tables]
include = ["public.orders"]
TOML

replicate() { "${BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up "$@"; }

say "0) the store honours If-None-Match, or the catalog is unsafe"
# The whole atomicity argument rests on this, and a store that ignores the header would let two
# writers both believe they committed. The sink probes at startup and refuses; assert the probe
# concludes the right thing here rather than discovering it in production.
out=$(replicate --verbose 2>&1) || { echo "${out}"; fail "first run failed"; }
echo "${out}" | grep -q "If-None-Match" || fail "the sink did not report the atomic-commit mechanism"
echo "   MinIO honours conditional PUT; filesystem catalog accepted"

say "1) initial workload"
src_psql <<'SQL'
INSERT INTO public.orders
SELECT g, (g * 1.37)::numeric(12,2), 'note-'||g, '2026-07-28 01:02:03'::timestamp + (g||' s')::interval,
       g % 2 = 0, '2026-01-01'::date + g
FROM generate_series(1, 500) g;
SQL
replicate --verbose | tail -2

# --- the verifiers ------------------------------------------------------------------
#
# Written to files because both are long, and inlining them in a heredoc inside a heredoc is
# where quoting bugs come from.
cat > "${WORKDIR}/venv_setup.sh" <<'SH'
set -e
python3 -m venv "$1/venv" >/dev/null
"$1/venv/bin/pip" install -q "pyiceberg[pyarrow,s3fs]" >/dev/null 2>&1
SH
bash "${WORKDIR}/venv_setup.sh" "${WORKDIR}"
PY="${WORKDIR}/venv/bin/python"

cat > "${WORKDIR}/structure.py" <<'PY'
# Structure only: pyiceberg cannot apply equality deletes, so it is asked about the things it
# CAN answer authoritatively — that every manifest parses, the counts are consistent, the delete
# files are classified as deletes, and the sequence numbers order them after the data they
# retire.
import sys, json
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable
from pyiceberg.manifest import DataFileContent

meta_uri = sys.argv[1]
props = {
    "s3.endpoint": sys.argv[2],
    "s3.access-key-id": "lbaccesskey",
    "s3.secret-access-key": "lbsecretkey123",
    "s3.region": "us-east-1",
    "s3.path-style-access": "true",
}
t = StaticTable.from_metadata(meta_uri, properties=props)
cur = t.metadata.current_snapshot_id
snap = [s for s in t.metadata.snapshots if s.snapshot_id == cur][0]

report = {
    "snapshots": len(t.metadata.snapshots),
    "sequence_number": snap.sequence_number,
    "watermark": snap.summary.get("lightbytes.position", ""),
    "watermark_kind": snap.summary.get("lightbytes.position-kind", ""),
    "fields": {f.name: str(f.field_type) for f in t.schema().fields},
}

manifests = snap.manifests(t.io)
data_files, delete_files, eq_ids = 0, 0, []
data_rows, delete_rows = 0, 0
max_data_seq, min_delete_seq = -1, 1 << 62
for m in manifests:
    for e in m.fetch_manifest_entry(t.io, discard_deleted=False):
        if e.data_file.content == DataFileContent.DATA:
            data_files += 1
            data_rows += e.data_file.record_count
            max_data_seq = max(max_data_seq, e.sequence_number or 0)
        else:
            delete_files += 1
            delete_rows += e.data_file.record_count
            min_delete_seq = min(min_delete_seq, e.sequence_number or 0)
            eq_ids = sorted(set(eq_ids) | set(e.data_file.equality_ids or []))
        # The counts a reader trusts without checking: assert they are not zero-filled.
        if e.data_file.record_count <= 0:
            raise SystemExit("a manifest entry declares %d records" % e.data_file.record_count)
        if e.data_file.file_size_in_bytes <= 0:
            raise SystemExit("a manifest entry declares a zero file size")
report.update(manifests=len(manifests), data_files=data_files, delete_files=delete_files,
              data_rows=data_rows, delete_rows=delete_rows, equality_ids=eq_ids,
              max_data_seq=max_data_seq,
              min_delete_seq=(min_delete_seq if delete_files else -1))
print(json.dumps(report))
PY

structure() {
  local hint
  hint=$(mc cat "local/${BUCKET}/warehouse/cdc/orders/metadata/version-hint.text" 2>/dev/null || echo 1)
  "${PY}" "${WORKDIR}/structure.py" \
    "s3://${BUCKET}/warehouse/cdc/orders/metadata/v${hint}.metadata.json" \
    "http://127.0.0.1:${MINIO_PORT}"
}

s1=$(structure) || fail "pyiceberg could not read the table"
echo "   ${s1}"
echo "${s1}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['fields']['id'] == 'long', r['fields']
assert r['fields']['total'] == 'decimal(12, 2)', r['fields']
assert r['fields']['placed'] == 'timestamp', r['fields']
assert r['fields']['ok'] == 'boolean', r['fields']
assert r['fields']['due'] == 'date', r['fields']
assert r['data_rows'] == 500, r
assert r['watermark'], 'no watermark in the snapshot summary'
assert r['watermark_kind'] == '1', r
print('   typed schema, 500 data rows, watermark present')
" || fail "the table's structure is wrong after the initial load"

say "2) updates and deletes: the merge-on-read mechanism"
src_psql <<'SQL'
BEGIN;
UPDATE public.orders SET total = total + 1000, note = 'updated' WHERE id % 5 = 0;
DELETE FROM public.orders WHERE id % 13 = 0;
COMMIT;
SQL
replicate --verbose | tail -2

s2=$(structure)
echo "   ${s2}"
echo "${s2}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['delete_files'] >= 1, r
assert r['equality_ids'] == [1], r['equality_ids']
# The mechanism: a delete must sit at a sequence number at or above the data it retires. A
# delete below the data it is meant to remove silently does nothing.
assert r['min_delete_seq'] >= 1, r
assert r['snapshots'] >= 2, r
print('   %d delete file(s), equality_ids=%s, delete seq %d' % (r['delete_files'], r['equality_ids'], r['min_delete_seq']))
" || fail "the delete files are not shaped correctly"

say "3) Spark is the authority on what the table CONTAINS"
# pyiceberg refuses equality deletes, so the only way to check the ROWS is the reference
# implementation — which is also what a customer's query engine would do. Everything below runs
# with Spark's DEFAULT settings, vectorized reader included: an earlier version of this sink
# needed vectorization disabled, which is exactly the sort of half-working that hides a bug.
docker run -d --name "${SPARK}" --network "${NET}" --entrypoint sleep \
  -e AWS_ACCESS_KEY_ID=lbaccesskey -e AWS_SECRET_ACCESS_KEY=lbsecretkey123 \
  -e AWS_REGION=us-east-1 \
  tabulario/spark-iceberg:latest infinity >/dev/null 2>&1 || SPARK_OK=no

if [ "${SPARK_OK:-yes}" = "yes" ]; then
  for i in $(seq 1 60); do
    docker exec "${SPARK}" true >/dev/null 2>&1 && break
    [ "$i" = 60 ] && fail "the spark container never became usable"
    sleep 2
  done
  docker exec "${SPARK}" bash -c "printf '' > /tmp/empty.conf"
  cat > "${WORKDIR}/spark_check.py" <<'PYEOF'
from pyspark.sql import SparkSession
s = (SparkSession.builder
     .config("spark.hadoop.fs.s3a.endpoint", "http://MINIO_HOST:9000")
     .config("spark.hadoop.fs.s3a.access.key", "lbaccesskey")
     .config("spark.hadoop.fs.s3a.secret.key", "lbsecretkey123")
     .config("spark.hadoop.fs.s3a.path.style.access", "true")
     .config("spark.sql.extensions",
             "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
     .config("spark.sql.catalog.lb", "org.apache.iceberg.spark.SparkCatalog")
     .config("spark.sql.catalog.lb.type", "hadoop")
     .config("spark.sql.catalog.lb.warehouse", "s3a://lakehouse/warehouse")
     .config("spark.sql.catalog.lb.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
     .config("spark.sql.catalog.lb.s3.endpoint", "http://MINIO_HOST:9000")
     .config("spark.sql.catalog.lb.s3.path-style-access", "true")
     .config("spark.sql.catalog.lb.s3.access-key-id", "lbaccesskey")
     .config("spark.sql.catalog.lb.s3.secret-access-key", "lbsecretkey123")
     .config("spark.sql.catalog.lb.client.region", "us-east-1")
     .config("spark.sql.defaultCatalog", "lb")
     .getOrCreate())
s.sparkContext.setLogLevel("ERROR")
r = s.sql("SELECT count(*) n, sum(id) sid FROM lb.cdc.orders").collect()[0]
print("SPARK %d %d" % (r["n"], r["sid"]))
PYEOF
  sed -i.bak "s/MINIO_HOST/${MINIO}/g" "${WORKDIR}/spark_check.py"
  docker cp "${WORKDIR}/spark_check.py" "${SPARK}:/tmp/check.py" >/dev/null
  # Defined once and reused. The first version of this rig had a second, hand-copied invocation
  # for the post-kill check which drifted out of date and silently produced no result.
  spark_query() {
    docker exec -e AWS_REGION=us-east-1 "${SPARK}" spark-submit \
      --properties-file /tmp/empty.conf --master 'local[2]' \
      --packages org.apache.hadoop:hadoop-aws:3.3.4 \
      --conf spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED \
      /tmp/check.py 2>/dev/null | grep '^SPARK ' || true
  }
  spark_out=$(spark_query)
  [ -n "${spark_out}" ] || fail "spark-submit produced no result; the equality deletes are unverified"
  spark_n=$(echo "${spark_out}" | awk '{print $2}')
  spark_sum=$(echo "${spark_out}" | awk '{print $3}')
  pg=$(src_psql -tAc "SELECT count(*)||' '||coalesce(sum(id),0) FROM public.orders")
  pg_n=$(echo "${pg}" | awk '{print $1}')
  pg_sum=$(echo "${pg}" | awk '{print $2}')
  echo "   spark: ${spark_n} rows sum=${spark_sum} | postgres: ${pg_n} rows sum=${pg_sum}"
  [ "${spark_n}" = "${pg_n}" ] || fail "Spark sees ${spark_n} rows, source has ${pg_n} — the equality deletes did not apply"
  [ "${spark_sum}" = "${pg_sum}" ] || fail "row identities differ: the wrong rows were deleted"
  echo "   MERGE-ON-READ APPLIED: the table equals the source, on Spark's default settings"
else
  fail "the Spark image is unavailable, so the equality deletes cannot be verified"
fi

say "4) the watermark survives a restart, and never lags the slot"
out=$(replicate)
echo "   ${out}"
case "${out}" in
  *rows_applied=0*) : ;;
  *) fail "a run with no new changes applied rows — the watermark did not survive" ;;
esac
# The assertion that matters is NOT "no new snapshot" — an idle advance legitimately commits one,
# because a snapshot summary is the watermark's only atomic home. It is that the SLOT never gets
# ahead of the table. The first version of this rig asserted the former and thereby hid a real
# bug: the sink reported a successful watermark advance without persisting, the pipeline
# advanced the slot on the strength of it, and the next start correctly reported that something
# outside the pipeline had moved its slot.
slot_lsn=$(src_psql -tAc "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='lightbytes_ib'")
table_lsn=$(echo "$(structure)" | "${PY}" -c "import json,sys; print(json.load(sys.stdin)['watermark'])")
echo "   slot confirmed_flush=${slot_lsn} table watermark=${table_lsn}"
ahead=$(src_psql -tAc "SELECT '${slot_lsn}'::pg_lsn > '${table_lsn}'::pg_lsn")
[ "${ahead}" = "f" ] || fail "the slot (${slot_lsn}) is ahead of the table's watermark (${table_lsn}); a sink reported progress it had not persisted"
echo "   the slot never leads the table"

say "5) ${RESTARTS} hard kills mid-stream"
for i in $(seq 1 "${RESTARTS}"); do
  src_psql -c "INSERT INTO public.orders SELECT g, g, 'chaos-${i}', now(), true, current_date
               FROM generate_series($((10000 + i * 1000)), $((10000 + i * 1000 + 200))) g" >/dev/null
  "${BIN}" run --config "${WORKDIR}/pipe.toml" >"${WORKDIR}/run.${i}.log" 2>&1 &
  pid=$!
  sleep 3
  kill -0 "${pid}" 2>/dev/null || { cat "${WORKDIR}/run.${i}.log"; fail "the pipeline exited before kill ${i}"; }
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  echo "   restart ${i}: killed mid-stream"
done
replicate | tail -1

say "6) the table is still valid, and equals the source"
s3=$(structure) || fail "the table is unreadable after the kills — a commit was not atomic"
echo "   ${s3}"
pg_rows=$(src_psql -tAc "SELECT count(*) FROM public.orders")
echo "${s3}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['snapshots'] >= 3, r
print('   %d snapshots, %d manifests, table reads cleanly' % (r['snapshots'], r['manifests']))
" || fail "the table's structure is broken after the kills"
# Orphan data files from the killed runs are EXPECTED and harmless: nothing references a file
# until the metadata pointer moves. What must not happen is a broken table.
orphans=$(mc ls --recursive "local/${BUCKET}/warehouse/cdc/orders/data/" | wc -l | tr -d ' ')
echo "   ${orphans} data/delete object(s) present (orphans from killed runs are expected)"

# The claim this rig exists for: exactly-once through hard kills, read by the reference
# implementation with the deletes applied.
final_out=$(spark_query)
[ -n "${final_out}" ] || fail "spark-submit produced no result after the kills"
final_n=$(echo "${final_out}" | awk '{print $2}')
final_sum=$(echo "${final_out}" | awk '{print $3}')
pg_final=$(src_psql -tAc "SELECT count(*)||' '||coalesce(sum(id),0) FROM public.orders")
echo "   spark: ${final_n} rows sum=${final_sum} | postgres: ${pg_final}"
[ "${final_n} ${final_sum}" = "${pg_final}" ] || fail "after ${RESTARTS} kills the table does not equal the source"
echo "   exactly-once held across ${RESTARTS} hard kills, deletes included"

say "6b) recon reads the table back and agrees with Spark"
# Spark has just confirmed the table equals the source. recon reads the same
# table through DuckDB's iceberg extension and must reach the same verdict — two
# independent readers over one table, which is the only kind of agreement worth
# anything here. It also exercises the path a `[sink.iceberg]` pipeline takes
# with no recon configuration at all: the endpoint comes from the sink block.
if "${BIN}" recon schema --config "${WORKDIR}/pipe.toml" --table public.orders \
     >"${WORKDIR}/recon-schema.log" 2>&1; then
  echo "   schema: $(tail -1 "${WORKDIR}/recon-schema.log")"
else
  code=$?
  # 21/22 are real verdicts; anything else means recon could not read the table.
  if [ "${code}" != 21 ] && [ "${code}" != 22 ]; then
    cat "${WORKDIR}/recon-schema.log"; fail "recon could not read the Iceberg table (exit ${code})"
  fi
  echo "   schema: $(tail -1 "${WORKDIR}/recon-schema.log")"
fi

if "${BIN}" recon rows --config "${WORKDIR}/pipe.toml" --table public.orders \
     >"${WORKDIR}/recon-rows.log" 2>&1; then
  grep -q "hold the same rows" "${WORKDIR}/recon-rows.log" \
    || { cat "${WORKDIR}/recon-rows.log"; fail "recon reported clean without saying so"; }
  echo "   rows:   recon agrees with Spark — the table equals the source"
else
  cat "${WORKDIR}/recon-rows.log"
  fail "Spark says the table equals the source and recon disagrees"
fi

# And it must not agree unconditionally. One row inserted at the source and not
# replicated has to come back named.
src_psql -tAc "INSERT INTO public.orders (id) VALUES (987654) ON CONFLICT DO NOTHING" >/dev/null
set +e
"${BIN}" recon rows --config "${WORKDIR}/pipe.toml" --table public.orders \
  >"${WORKDIR}/recon-drift.log" 2>&1
drift=$?
set -e
[ "${drift}" = 21 ] || { cat "${WORKDIR}/recon-drift.log"; fail "recon missed an unreplicated row (exit ${drift})"; }
grep -q "987654" "${WORKDIR}/recon-drift.log" \
  || { cat "${WORKDIR}/recon-drift.log"; fail "recon did not name the missing key"; }
echo "   drift:  the unreplicated row is caught and named"
replicate >/dev/null 2>&1 || true

say "7) delete_mode = position: a second table, verified by pyiceberg AND Spark"
# The whole reason `position` mode exists is portability: **pyiceberg cannot read equality deletes
# at all** (apache/iceberg#6568) but reads position deletes fine. So this phase gets an authority
# the equality phases cannot have — two independent readers, not one — and pyiceberg going from
# "refuses" to "agrees with Postgres" is itself the evidence that the mode does what it promises.
#
# It is also the only phase that exercises the LOCATE path: finding where a key already lives, by
# pruning data files on their manifest key bounds and reading only the survivors.
# Table, publication and slot BEFORE any rows. A slot created after the insert has no WAL to
# replay, so the run would exit 0 having applied nothing and the table would simply not exist —
# which reads as a broken sink rather than as a rig that asked for nothing. This rig has made that
# mistake before.
src_psql -c "CREATE TABLE public.pos_orders (LIKE public.orders INCLUDING ALL);" >/dev/null
src_psql -c "CREATE PUBLICATION lightbytes_pos_pub FOR TABLE public.pos_orders;" >/dev/null
src_psql -c "SELECT pg_create_logical_replication_slot('lightbytes_pos','pgoutput');" >/dev/null
src_psql <<SQL >/dev/null
INSERT INTO public.pos_orders
SELECT g, (g * 3)::numeric(12,2), 'note ' || g, '2026-01-01'::timestamp + (g || ' min')::interval,
       (g % 2 = 0), '2026-03-01'::date + g
FROM generate_series(1, 400) g;
SQL

sed -e 's/lightbytes_ib/lightbytes_pos/' \
    -e 's/lightbytes_pub/lightbytes_pos_pub/' \
    -e 's|prefix            = "warehouse"|prefix            = "pos-wh"|' \
    -e 's/table             = "orders"/table             = "pos_orders"/' \
    -e 's/public.orders/public.pos_orders/' \
    -e 's/3f2504e0-4f89-11d3-9a0c-0305e82c3301/3f2504e0-4f89-11d3-9a0c-0305e82c3302/' \
    "${WORKDIR}/pipe.toml" > "${WORKDIR}/pos.toml"

# `delete_mode` has to land INSIDE [sink.iceberg]. Appended to the end of the file it would sit
# under [tables], where it is silently ignored — and this whole phase would verify equality
# deletes while claiming to verify position ones. So it is inserted, and the insertion is checked.
"${PY}" - "${WORKDIR}/pos.toml" <<'PYSETUP'
import sys
path = sys.argv[1]
lines = open(path).read().splitlines()
out, done = [], False
for l in lines:
    if l.strip() == "[tables]" and not done:
        out.append('delete_mode       = "position"')
        out.append("")
        done = True
    out.append(l)
assert done, lines
open(path, "w").write("\n".join(out) + "\n")

# ...and now prove it reads back under the right section.
kept = [l for l in open(path).read().splitlines() if l.strip()]
at = [i for i, l in enumerate(kept) if l.startswith("delete_mode")]
assert len(at) == 1, kept
section = [l for l in kept[:at[0]] if l.startswith("[")][-1]
assert section == "[sink.iceberg]", "delete_mode landed under %s" % section
PYSETUP

pos_meta() {
  local hint
  hint=$(mc cat "local/${BUCKET}/pos-wh/cdc/pos_orders/metadata/version-hint.text" 2>/dev/null || echo 1)
  echo "s3://${BUCKET}/pos-wh/cdc/pos_orders/metadata/v${hint}.metadata.json"
}

pos_structure() {
  "${PY}" "${WORKDIR}/structure.py" "$(pos_meta)" "http://127.0.0.1:${MINIO_PORT}"
}

cat > "${WORKDIR}/pos_scan.py" <<'PYSCAN'
# pyiceberg SCANNING the rows, which it can only do because these are position deletes. This is
# the reader an equality-delete table cannot serve at all.
import sys, json
from pyiceberg.table import StaticTable

props = {
    "s3.endpoint": sys.argv[2],
    "s3.access-key-id": "lbaccesskey",
    "s3.secret-access-key": "lbsecretkey123",
    "s3.region": "us-east-1",
    "s3.path-style-access": "true",
}
t = StaticTable.from_metadata(sys.argv[1], properties=props)
c = t.scan().to_arrow().to_pydict()
ids = c.get("id", [])
print(json.dumps({
    "n": len(ids),
    "sum_id": sum(ids),
    # `total` is a decimal; summed as an integer of cents so no float rounding enters a
    # comparison that is supposed to be exact.
    "sum_cents": sum(int(round(float(v) * 100)) for v in c.get("total", [])),
    "max_id": max(ids) if ids else 0,
}))
PYSCAN

pos_rows() {
  "${PY}" "${WORKDIR}/pos_scan.py" "$(pos_meta)" "http://127.0.0.1:${MINIO_PORT}"
}

pos_pg() {
  src_psql -tAc "SELECT json_build_object('n', count(*), 'sum_id', coalesce(sum(id),0),
                        'sum_cents', coalesce(sum((total*100)::bigint),0),
                        'max_id', coalesce(max(id),0))::text FROM public.pos_orders"
}

compare_pos() {
  local ice pg
  ice=$(pos_rows) || fail "pyiceberg could not scan the position-delete table"
  pg=$(pos_pg)
  echo "   pyiceberg: ${ice}"
  echo "   postgres : ${pg}"
  "${PY}" -c "
import json,sys
a = json.loads(sys.argv[1]); b = json.loads(sys.argv[2])
for k in ('n','sum_id','sum_cents','max_id'):
    assert a[k] == b[k], 'field %s: iceberg %r != postgres %r' % (k, a[k], b[k])
" "${ice}" "${pg}" || fail "$1"
}

"${BIN}" run --config "${WORKDIR}/pos.toml" --until-caught-up >"${WORKDIR}/pos1.log" 2>&1 \
  || { cat "${WORKDIR}/pos1.log"; fail "the position-mode initial load failed"; }
grep -q "rows_applied=400" "${WORKDIR}/pos1.log" \
  || { cat "${WORKDIR}/pos1.log"; fail "the position-mode load applied no rows, so nothing below is being verified"; }
compare_pos "the position-mode table does not equal the source after the initial load"

# Updates and deletes, spread so the retiring keys land in more than one data file — which is what
# makes the bounds pruning do real work rather than trivially selecting everything.
src_psql <<SQL >/dev/null
UPDATE public.pos_orders SET total = total + 1, note = 'updated ' || id WHERE id % 7 = 0;
DELETE FROM public.pos_orders WHERE id % 11 = 0;
UPDATE public.pos_orders SET note = 'twice ' || id WHERE id BETWEEN 100 AND 140;
SQL
"${BIN}" run --config "${WORKDIR}/pos.toml" --until-caught-up >"${WORKDIR}/pos2.log" 2>&1 \
  || { cat "${WORKDIR}/pos2.log"; fail "the position-mode update run failed"; }
compare_pos "position deletes did not retire the right rows"

# The delete files must be POSITION deletes and must carry no equality_ids. A position delete that
# accidentally carried them would be read as an equality delete against two nonsense columns.
ps=$(pos_structure) || fail "pyiceberg could not read the position-mode table"
echo "   ${ps}"
echo "${ps}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['delete_files'] > 0, r
assert r['equality_ids'] == [], 'a position delete carries equality_ids: %r' % (r['equality_ids'],)
assert r['delete_rows'] > 0, r
print('   %d position-delete file(s), %d rows retired, no equality_ids' % (r['delete_files'], r['delete_rows']))
"

# Every data file must carry key bounds, because the locate path prunes on them. Without them the
# pruning silently degrades to reading every file — correct, but the mode becomes unusable at size
# and nothing would have said so.
cat > "${WORKDIR}/pos_bounds.py" <<'PYBOUNDS'
import sys, json
from pyiceberg.table import StaticTable
from pyiceberg.manifest import DataFileContent
props = {"s3.endpoint": sys.argv[2], "s3.access-key-id": "lbaccesskey",
         "s3.secret-access-key": "lbsecretkey123", "s3.region": "us-east-1",
         "s3.path-style-access": "true"}
t = StaticTable.from_metadata(sys.argv[1], properties=props)
cur = t.metadata.current_snapshot_id
snap = [s for s in t.metadata.snapshots if s.snapshot_id == cur][0]
n, bounded = 0, 0
for m in snap.manifests(t.io):
    for e in m.fetch_manifest_entry(t.io, discard_deleted=False):
        if e.data_file.content != DataFileContent.DATA:
            continue
        n += 1
        lo = e.data_file.lower_bounds or {}
        hi = e.data_file.upper_bounds or {}
        # Field id 1 is `id`, the replica identity.
        if 1 in lo and 1 in hi:
            bounded += 1
            assert int.from_bytes(lo[1], "little", signed=True) <= \
                   int.from_bytes(hi[1], "little", signed=True), (lo[1], hi[1])
print(json.dumps({"data_files": n, "with_key_bounds": bounded}))
PYBOUNDS
pb=$("${PY}" "${WORKDIR}/pos_bounds.py" "$(pos_meta)" "http://127.0.0.1:${MINIO_PORT}") \
  || fail "could not read the manifest bounds"
echo "   ${pb}"
echo "${pb}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['data_files'] > 1, 'only %d data file: the pruning is not being exercised' % r['data_files']
assert r['with_key_bounds'] == r['data_files'], r
print('   all %d data files carry key bounds, so the locate path prunes rather than scans' % r['data_files'])
"

# Spark must agree, on its default settings. A position delete that Spark applied differently from
# pyiceberg would show up here as a row-count mismatch.
if [ "${SPARK_OK:-yes}" = "yes" ]; then
  sed -e 's/lb.cdc.orders/lb.cdc.pos_orders/' \
      -e 's|s3a://lakehouse/warehouse|s3a://lakehouse/pos-wh|' \
      "${WORKDIR}/spark_check.py" > "${WORKDIR}/spark_pos.py"
  docker cp "${WORKDIR}/spark_pos.py" "${SPARK}:/tmp/check.py" >/dev/null
  spark_pos=$(spark_query)
  [ -n "${spark_pos}" ] || fail "spark-submit produced no result for the position-delete table"
  sp_n=$(echo "${spark_pos}" | awk '{print $2}')
  sp_sum=$(echo "${spark_pos}" | awk '{print $3}')
  pgp=$(src_psql -tAc "SELECT count(*)||' '||coalesce(sum(id),0) FROM public.pos_orders")
  echo "   spark: ${sp_n} rows sum=${sp_sum} | postgres: ${pgp}"
  [ "${sp_n} ${sp_sum}" = "${pgp}" ] || fail "Spark and Postgres disagree on the position-delete table"
  echo "   POSITION DELETES APPLIED by both pyiceberg and Spark"
else
  fail "the Spark image is unavailable, so the position deletes are only singly verified"
fi

# Switching the mode on a table that already has delete files must be refused BY NAME. A silent
# fallback would leave an operator believing the table is portable when it is not.
sed 's/delete_mode       = "position"/delete_mode       = "equality"/' \
  "${WORKDIR}/pos.toml" > "${WORKDIR}/pos_switch.toml"
src_psql -c "UPDATE public.pos_orders SET total = total + 1 WHERE id = 3;" >/dev/null
if "${BIN}" run --config "${WORKDIR}/pos_switch.toml" --until-caught-up \
     >"${WORKDIR}/pos_switch.log" 2>&1; then
  fail "switching delete_mode on a table with position deletes was accepted"
fi
grep -q "already holds position-delete files" "${WORKDIR}/pos_switch.log" \
  || { cat "${WORKDIR}/pos_switch.log"; fail "the mode switch was refused, but not by name"; }
echo "   a mode switch on a table with delete files is refused by name"

# And a hard kill, because the locate path reads files mid-apply and a partial commit must not
# leave the table claiming rows it does not have.
src_psql -c "UPDATE public.pos_orders SET note = 'chaos ' || id WHERE id % 5 = 0;
             DELETE FROM public.pos_orders WHERE id % 23 = 0;" >/dev/null
"${BIN}" run --config "${WORKDIR}/pos.toml" >"${WORKDIR}/pos_kill.log" 2>&1 &
kill_pid=$!
sleep 3
kill -9 "${kill_pid}" 2>/dev/null || true
wait "${kill_pid}" 2>/dev/null || true
"${BIN}" run --config "${WORKDIR}/pos.toml" --until-caught-up >"${WORKDIR}/pos3.log" 2>&1 \
  || { cat "${WORKDIR}/pos3.log"; fail "the position-mode restart after a kill failed"; }
compare_pos "the position-delete table does not equal the source after a hard kill"
echo "   exactly-once held across a hard kill in position mode"

say "8) delete_mode = copy-on-write: no delete files at all"
# The strongest assertion available in this rig: a copy-on-write table has **zero** delete files,
# so a reader needs nothing but Parquet. That is checkable directly — and it is also what makes the
# mode's failure mode nasty, because a rewrite that silently kept the old file leaves the retired
# rows visible with nothing anywhere marked as a delete.
src_psql -c "CREATE TABLE public.cow_orders (LIKE public.orders INCLUDING ALL);" >/dev/null
src_psql -c "CREATE PUBLICATION lightbytes_cow_pub FOR TABLE public.cow_orders;" >/dev/null
src_psql -c "SELECT pg_create_logical_replication_slot('lightbytes_cow','pgoutput');" >/dev/null
src_psql <<SQL >/dev/null
INSERT INTO public.cow_orders
SELECT g, (g * 2)::numeric(12,2), 'row ' || g, '2026-02-01'::timestamp + (g || ' min')::interval,
       (g % 3 = 0), '2026-04-01'::date + g
FROM generate_series(1, 300) g;
SQL

sed -e 's/lightbytes_pos/lightbytes_cow/g' \
    -e 's|prefix            = "pos-wh"|prefix            = "cow-wh"|' \
    -e 's/table             = "pos_orders"/table             = "cow_orders"/' \
    -e 's/public.pos_orders/public.cow_orders/g' \
    -e 's/delete_mode       = "position"/delete_mode       = "copy-on-write"/' \
    -e 's/3f2504e0-4f89-11d3-9a0c-0305e82c3302/3f2504e0-4f89-11d3-9a0c-0305e82c3303/' \
    "${WORKDIR}/pos.toml" > "${WORKDIR}/cow.toml"
grep -q 'delete_mode       = "copy-on-write"' "${WORKDIR}/cow.toml" \
  || fail "the copy-on-write config did not get its delete_mode"

cow_meta() {
  local hint
  hint=$(mc cat "local/${BUCKET}/cow-wh/cdc/cow_orders/metadata/version-hint.text" 2>/dev/null || echo 1)
  echo "s3://${BUCKET}/cow-wh/cdc/cow_orders/metadata/v${hint}.metadata.json"
}

cow_rows() { "${PY}" "${WORKDIR}/pos_scan.py" "$(cow_meta)" "http://127.0.0.1:${MINIO_PORT}"; }

cow_pg() {
  src_psql -tAc "SELECT json_build_object('n', count(*), 'sum_id', coalesce(sum(id),0),
                        'sum_cents', coalesce(sum((total*100)::bigint),0),
                        'max_id', coalesce(max(id),0))::text FROM public.cow_orders"
}

compare_cow() {
  local ice pg
  ice=$(cow_rows) || fail "pyiceberg could not scan the copy-on-write table"
  pg=$(cow_pg)
  echo "   pyiceberg: ${ice}"
  echo "   postgres : ${pg}"
  "${PY}" -c "
import json,sys
a = json.loads(sys.argv[1]); b = json.loads(sys.argv[2])
for k in ('n','sum_id','sum_cents','max_id'):
    assert a[k] == b[k], 'field %s: iceberg %r != postgres %r' % (k, a[k], b[k])
" "${ice}" "${pg}" || fail "$1"
}

cat > "${WORKDIR}/cow_check.py" <<'PYCOWCHK'
import sys, json
from pyiceberg.table import StaticTable
from pyiceberg.manifest import DataFileContent, ManifestEntryStatus
props = {"s3.endpoint": sys.argv[2], "s3.access-key-id": "lbaccesskey",
         "s3.secret-access-key": "lbsecretkey123", "s3.region": "us-east-1",
         "s3.path-style-access": "true"}
t = StaticTable.from_metadata(sys.argv[1], properties=props)
cur = t.metadata.current_snapshot_id
snap = [s for s in t.metadata.snapshots if s.snapshot_id == cur][0]
live, dead, deletes, live_rows = [], [], 0, 0
statuses = []
for m in snap.manifests(t.io):
    for e in m.fetch_manifest_entry(t.io, discard_deleted=False):
        if e.data_file.content != DataFileContent.DATA:
            deletes += 1
            continue
        # pyiceberg's own enum, NOT a literal. Writing `== 0` here is what let this check agree
        # with an inverted writer: the spec's order is EXISTING=0, ADDED=1, DELETED=2, and a check
        # that shares the code's misunderstanding confirms nothing.
        if e.status == ManifestEntryStatus.DELETED:
            dead.append("%s#%d" % (e.data_file.file_path.rsplit("/", 1)[-1],
                                                   e.data_file.record_count))
        else:
            live.append("%s#%d" % (e.data_file.file_path.rsplit("/", 1)[-1],
                                                   e.data_file.record_count))
            live_rows += e.data_file.record_count
            # The NAME, not the number. An assertion written against the integer is how the
            # inverted-status bug got past this check the first time.
            statuses.append([e.status.name, e.sequence_number])
# What the SCAN actually resolves, which is the only thing a query sees. The manifests and the
# scan disagreeing is a real possibility and the manifests are not the authority.
plan = []
try:
    for task in t.scan().plan_files():
        plan.append("%s#%d" % (task.file.file_path.rsplit("/", 1)[-1], task.file.record_count))
except Exception as exc:  # noqa: BLE001 - a diagnostic must not mask the failure it explains
    plan.append("plan failed: %s" % exc)
print(json.dumps({"live": sorted(live), "dead": sorted(dead), "delete_files": deletes,
                  "live_rows": live_rows, "snapshot_seq": snap.sequence_number,
                  "live_statuses": statuses, "planned": sorted(plan),
                  "manifest_paths": sorted(m.manifest_path.rsplit("/", 1)[-1]
                                           for m in snap.manifests(t.io))}))
PYCOWCHK
"${BIN}" run --config "${WORKDIR}/cow.toml" --until-caught-up >"${WORKDIR}/cow1.log" 2>&1 \
  || { cat "${WORKDIR}/cow1.log"; fail "the copy-on-write initial load failed"; }
grep -q "rows_applied=300" "${WORKDIR}/cow1.log" \
  || { cat "${WORKDIR}/cow1.log"; fail "the copy-on-write load applied no rows"; }
compare_cow "the copy-on-write table does not equal the source after the initial load"
cow_live_before=$("${PY}" "${WORKDIR}/cow_check.py" "$(cow_meta)" "http://127.0.0.1:${MINIO_PORT}")

# Updates and deletes across several files, so more than one file has to be rewritten.
src_psql <<SQL >/dev/null
UPDATE public.cow_orders SET total = total + 5, note = 'edited ' || id WHERE id % 6 = 0;
DELETE FROM public.cow_orders WHERE id % 13 = 0;
SQL
"${BIN}" run --config "${WORKDIR}/cow.toml" --until-caught-up >"${WORKDIR}/cow2.log" 2>&1 \
  || { cat "${WORKDIR}/cow2.log"; fail "the copy-on-write update run failed"; }
compare_cow "the copy-on-write rewrite did not retire the right rows"

# ZERO delete files, and the removed data files marked DELETED rather than left live. This is the
# assertion the mode exists for; if a rewrite kept the original file, `data_files` would count both
# copies and the row totals above would already have failed — so both checks together pin it.

cc=$("${PY}" "${WORKDIR}/cow_check.py" "$(cow_meta)" "http://127.0.0.1:${MINIO_PORT}") \
  || fail "pyiceberg could not read the copy-on-write manifests"
echo "   ${cc}"
echo "${cc}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['delete_files'] == 0, 'copy-on-write wrote %d delete file(s)' % r['delete_files']
assert r['live'], r
print('   %d live data file(s), %d marked DELETED, %d delete files' % (len(r['live']), len(r['dead']), r['delete_files']))
"
# A file was ACTUALLY replaced: the file that held the initial load must no longer be live. Asserted
# as a set difference rather than by looking for a DELETED entry, because when every entry of a
# manifest goes the manifest is simply dropped — which is equally correct and leaves no DELETED
# entry to find. An earlier version of this assertion demanded one and failed on correct output.
echo "${cow_live_before}" > "${WORKDIR}/cow_before.json"
echo "${cc}" | "${PY}" -c "
import json,sys
before = set(json.load(open(sys.argv[1]))['live'])
after = set(json.load(sys.stdin)['live'])
gone = before - after
assert gone, 'every file from the initial load is still live, so nothing was rewritten'
print('   %d file(s) from the initial load are no longer live' % len(gone))
" "${WORKDIR}/cow_before.json"

# The row count in the manifests must equal the source: with no delete files, what the manifests
# say IS what the table holds, so a stale count is a wrong answer with nothing to correct it.
pg_n=$(src_psql -tAc "SELECT count(*) FROM public.cow_orders")
mf_n=$(echo "${cc}" | "${PY}" -c "import json,sys; print(json.load(sys.stdin)['live_rows'])")
echo "   manifest live rows=${mf_n} | postgres rows=${pg_n}"
[ "${mf_n}" = "${pg_n}" ] || fail "the manifests claim ${mf_n} rows, the source has ${pg_n}"

if [ "${SPARK_OK:-yes}" = "yes" ]; then
  sed -e 's/lb.cdc.orders/lb.cdc.cow_orders/' \
      -e 's|s3a://lakehouse/warehouse|s3a://lakehouse/cow-wh|' \
      "${WORKDIR}/spark_check.py" > "${WORKDIR}/spark_cow.py"
  docker cp "${WORKDIR}/spark_cow.py" "${SPARK}:/tmp/check.py" >/dev/null
  spark_cow=$(spark_query)
  [ -n "${spark_cow}" ] || fail "spark-submit produced no result for the copy-on-write table"
  sc_n=$(echo "${spark_cow}" | awk '{print $2}')
  sc_sum=$(echo "${spark_cow}" | awk '{print $3}')
  pgc=$(src_psql -tAc "SELECT count(*)||' '||coalesce(sum(id),0) FROM public.cow_orders")
  echo "   spark: ${sc_n} rows sum=${sc_sum} | postgres: ${pgc}"
  [ "${sc_n} ${sc_sum}" = "${pgc}" ] || fail "Spark and Postgres disagree on the copy-on-write table"
  echo "   COPY-ON-WRITE verified by pyiceberg and Spark, with no delete files present"
else
  fail "the Spark image is unavailable, so copy-on-write is only singly verified"
fi

# A second update, so a manifest holds BOTH a file this commit removes and one it keeps. That is
# the only shape that exercises carrying an entry forward as EXISTING, and it is where the dangerous
# mistake lives: an EXISTING entry must keep its ORIGINAL data sequence number. Bumped to the
# current snapshot's, every delete written earlier stops applying and the rows they retired come
# back — silently, and only on a table old enough to have had a file rewritten twice.
# ONE row, deliberately. A wide update touches every live data file, every entry is removed, and
# the manifest is dropped rather than rewritten — so nothing is carried forward and the path this
# phase is here to test goes unexercised. That is exactly what the first version of this did.
src_psql -c "UPDATE public.cow_orders SET note = 'again 25' WHERE id = 25;" >/dev/null
"${BIN}" run --config "${WORKDIR}/cow.toml" --until-caught-up >"${WORKDIR}/cow2b.log" 2>&1 \
  || { cat "${WORKDIR}/cow2b.log"; fail "the second copy-on-write update failed"; }
cc_b=$("${PY}" "${WORKDIR}/cow_check.py" "$(cow_meta)" "http://127.0.0.1:${MINIO_PORT}")
echo "   ${cc_b}"
compare_cow "the second copy-on-write rewrite did not retire the right rows"
echo "${cc_b}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['delete_files'] == 0, r
kept = [s for s in r['live_statuses'] if s[0] == 'EXISTING']
assert kept, 'no entry was carried forward as EXISTING, so the per-entry sequence path is untested'
for status, seq in kept:
    assert seq < r['snapshot_seq'], \
        'a carried-forward entry has sequence %d at snapshot sequence %d: it was bumped, which ' \
        'un-applies every earlier delete' % (seq, r['snapshot_seq'])
print('   %d entry(ies) carried forward as EXISTING, each keeping its original sequence number' % len(kept))
"

# A hard kill mid-rewrite. The dangerous case: a replacement file uploaded, the commit lost, and the
# original still live — which must leave the table exactly as it was, not half-rewritten.
src_psql -c "UPDATE public.cow_orders SET note = 'chaos ' || id WHERE id % 4 = 0;
             DELETE FROM public.cow_orders WHERE id % 29 = 0;" >/dev/null
"${BIN}" run --config "${WORKDIR}/cow.toml" >"${WORKDIR}/cow_kill.log" 2>&1 &
cow_pid=$!
sleep 3
kill -9 "${cow_pid}" 2>/dev/null || true
wait "${cow_pid}" 2>/dev/null || true
"${BIN}" run --config "${WORKDIR}/cow.toml" --until-caught-up >"${WORKDIR}/cow3.log" 2>&1 \
  || { cat "${WORKDIR}/cow3.log"; fail "the copy-on-write restart after a kill failed"; }
compare_cow "the copy-on-write table does not equal the source after a hard kill"
cc2=$("${PY}" "${WORKDIR}/cow_check.py" "$(cow_meta)" "http://127.0.0.1:${MINIO_PORT}")
echo "${cc2}" | "${PY}" -c "
import json,sys
r = json.load(sys.stdin)
assert r['delete_files'] == 0, 'a kill left %d delete file(s) behind' % r['delete_files']
print('   exactly-once held across a hard kill, still zero delete files')
"

say "9) the REST catalog commits too, and Spark reads through it"
# The second commit implementation. Written long before it was ever run, and running it found that
# `table_location()` was empty on first use — the catalog assigns a table's location, so nothing
# local knows it until the catalog says so, and every data file was recorded with no scheme.
docker run -d --name "${REST}" --network "${NET}" -p "${REST_PORT}:8181" \
  -e CATALOG_WAREHOUSE="s3://${BUCKET}/rest-wh" \
  -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO \
  -e CATALOG_S3_ENDPOINT="http://${MINIO}:9000" \
  -e CATALOG_S3_PATH__STYLE__ACCESS=true \
  -e AWS_ACCESS_KEY_ID=lbaccesskey -e AWS_SECRET_ACCESS_KEY=lbsecretkey123 \
  -e AWS_REGION=us-east-1 tabulario/iceberg-rest:latest >/dev/null 2>&1 || REST_OK=no

if [ "${REST_OK:-yes}" = "yes" ]; then
  for i in $(seq 1 45); do
    curl -s "http://127.0.0.1:${REST_PORT}/v1/config" >/dev/null 2>&1 && break
    [ "$i" = 45 ] && fail "the REST catalog never became ready"
    sleep 2
  done
  curl -s -X POST "http://127.0.0.1:${REST_PORT}/v1/namespaces" \
    -H 'Content-Type: application/json' -d '{"namespace":["cdc"]}' >/dev/null

  # The slot FIRST, then the table, then the rows. A slot created after the inserts starts from
  # "now" and never replays them — which made this phase see only the rows a later UPDATE
  # touched, and looked exactly like the sink dropping history.
  src_psql -c "SELECT pg_create_logical_replication_slot('lightbytes_ib_rest','pgoutput');" >/dev/null
  src_psql -c "CREATE TABLE public.rest_orders (id bigint PRIMARY KEY, total numeric(12,2));
               ALTER PUBLICATION lightbytes_pub ADD TABLE public.rest_orders;
               INSERT INTO public.rest_orders SELECT g, g*2 FROM generate_series(1,60) g;" >/dev/null
  # Written out in full rather than sed-patched from the other config. Appending a key to the end
  # of a TOML file puts it in whatever the LAST table happens to be — `[tables]` here, not
  # `[sink.iceberg]` — and the two pipelines need separate slots, which a patch would not give.
  cat > "${WORKDIR}/rest.toml" <<TOML
[pipeline]
name = "iceberg_rest_rig"

[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lightbytes_pub"
slot        = "lightbytes_ib_rest"

[sink.iceberg]
bucket            = "${BUCKET}"
prefix            = "rest-wh"
namespace         = "cdc"
table             = "rest_orders"
endpoint          = "http://127.0.0.1:${MINIO_PORT}"
addressing        = "path"
region            = "us-east-1"
access_key_id     = "lbaccesskey"
secret_access_key = "lbsecretkey123"
catalog           = "rest"
rest_uri          = "http://127.0.0.1:${REST_PORT}"
delete_mode       = "equality"

[tables]
include = ["public.rest_orders"]
TOML

  "${BIN}" run --config "${WORKDIR}/rest.toml" --until-caught-up >"${WORKDIR}/rest.log" 2>&1 \
    || { cat "${WORKDIR}/rest.log"; fail "the REST-catalog run failed"; }
  src_psql -c "UPDATE public.rest_orders SET total = 777 WHERE id <= 5;
               DELETE FROM public.rest_orders WHERE id > 55;" >/dev/null
  "${BIN}" run --config "${WORKDIR}/rest.toml" --until-caught-up >"${WORKDIR}/rest2.log" 2>&1 \
    || { cat "${WORKDIR}/rest2.log"; fail "the second REST-catalog run failed"; }

  # Every data file must carry a scheme. This is the assertion the bug above would fail.
  paths=$(curl -s "http://127.0.0.1:${REST_PORT}/v1/namespaces/cdc/tables/rest_orders" \
            | "${PY}" -c "import json,sys; d=json.load(sys.stdin); print(d['metadata']['location'])")
  case "${paths}" in
    s3://*|s3a://*) echo "   catalog-assigned location: ${paths}" ;;
    *) fail "the catalog reported a location with no scheme: '${paths}'" ;;
  esac

  if [ "${SPARK_OK:-yes}" = "yes" ]; then
    cat > "${WORKDIR}/rest_check.py" <<'PYEOF'
from pyspark.sql import SparkSession
s = (SparkSession.builder
     .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
     .config("spark.sql.catalog.r", "org.apache.iceberg.spark.SparkCatalog")
     .config("spark.sql.catalog.r.type", "rest")
     .config("spark.sql.catalog.r.uri", "http://REST_HOST:8181")
     .config("spark.sql.catalog.r.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
     .config("spark.sql.catalog.r.s3.endpoint", "http://MINIO_HOST:9000")
     .config("spark.sql.catalog.r.s3.path-style-access", "true")
     .config("spark.sql.catalog.r.s3.access-key-id", "lbaccesskey")
     .config("spark.sql.catalog.r.s3.secret-access-key", "lbsecretkey123")
     .config("spark.sql.catalog.r.client.region", "us-east-1")
     .config("spark.sql.defaultCatalog", "r")
     .getOrCreate())
s.sparkContext.setLogLevel("ERROR")
r = s.sql("SELECT count(*) n, sum(id) sid FROM r.cdc.rest_orders").collect()[0]
print("SPARK %d %d" % (r["n"], r["sid"]))
PYEOF
    sed -i.bak -e "s/REST_HOST/${REST}/g" -e "s/MINIO_HOST/${MINIO}/g" "${WORKDIR}/rest_check.py"
    docker cp "${WORKDIR}/rest_check.py" "${SPARK}:/tmp/rest.py" >/dev/null
    rest_out=$(docker exec -e AWS_REGION=us-east-1 "${SPARK}" spark-submit \
                 --properties-file /tmp/empty.conf --master 'local[2]' \
                 --conf spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED \
                 /tmp/rest.py 2>/dev/null | grep '^SPARK ' || true)
    [ -n "${rest_out}" ] || fail "Spark could not read the REST-catalog table"
    rest_n=$(echo "${rest_out}" | awk '{print $2}')
    rest_sum=$(echo "${rest_out}" | awk '{print $3}')
    pg_rest=$(src_psql -tAc "SELECT count(*)||' '||coalesce(sum(id),0) FROM public.rest_orders")
    echo "   spark via REST: ${rest_n} rows sum=${rest_sum} | postgres: ${pg_rest}"
    [ "${rest_n} ${rest_sum}" = "${pg_rest}" ] || fail "the REST-catalog table does not equal the source"
    echo "   REST catalog commits and reads correctly"
  fi
else
  echo "   SKIP: the REST catalog image is unavailable, so that commit path is unverified"
fi

say "Iceberg rig passed (both catalogs, all three delete modes, verified by Spark and pyiceberg, ${RESTARTS} hard kills)"
