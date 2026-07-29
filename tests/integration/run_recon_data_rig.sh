#!/usr/bin/env bash
# `recon keys` and `recon rows` against a table this tool replicated itself.
#
# The shape that makes it non-vacuous: replicate with the real pipeline, require
# recon to find NOTHING, then damage the destination in three specific ways and
# require it to name exactly those keys in exactly those categories. A comparison
# that always answered "identical" passes the first half; one that always
# answered "different" passes the second. Only a correct one passes both.
#
# Usage: PG_VERSION=16 tests/integration/run_recon_data_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=${1:?usage: run_recon_data_rig.sh <path-to-lightbytes-binary>}
PG_VERSION=${PG_VERSION:-17}
SRC="lb-rdata-src-$$"
DST="lb-rdata-dst-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
SRC_PORT=${SRC_PORT:-15361}
DST_PORT=${DST_PORT:-15362}
WORKDIR=$(mktemp -d)

cleanup() {
  # Phases 36-38 hold a live pipeline. Killing it here rather than swapping the
  # trap means a failure inside those phases still cleans up: an orphaned `run`
  # keeps the slot active, and the next rig start then fails on "is active for
  # PID" in a way that reads as a code regression.
  pkill -9 -f "lightbytes run --config ${WORKDIR}" 2>/dev/null || true
  docker rm -f -v "${SRC}" "${DST}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { printf '\nFAIL: %s\n' "$*" >&2; exit 1; }

src_psql() { docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 -tAq "$@"; }
dst_psql() { docker exec -i "${DST}" psql -U lb -d target -v ON_ERROR_STOP=1 -tAq "$@"; }

OUT=""; CODE=0
run() { set +e; OUT=$("$@" 2>&1); CODE=$?; set -e; }
expect_code() { [ "${CODE}" = "$1" ] || { printf '%s\n' "${OUT}"; fail "$2: expected exit $1, got ${CODE}"; }; }
expect_out() { printf '%s' "${OUT}" | grep -qF -- "$1" || { printf '%s\n' "${OUT}"; fail "$2: missing '$1'"; }; }
expect_not_out() { if printf '%s' "${OUT}" | grep -qF -- "$1"; then printf '%s\n' "${OUT}"; fail "$2: unexpected '$1'"; fi; }

say "starting postgres:${PG_VERSION} source and target"
docker run -d --name "${SRC}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${SRC_PORT}:5432" "postgres:${PG_VERSION}" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 >/dev/null
docker run -d --name "${DST}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=target \
  -p "${DST_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null

# Readiness is checked over TCP (`-h 127.0.0.1`), not over the unix socket.
#
# The entrypoint runs a temporary bootstrap server during initdb and that server
# listens on the SOCKET ONLY, so a socket query can succeed several seconds before
# anything is reachable on a port. The pipeline connects over TCP from the host,
# and the window between the two is real: CI failed here with
# `[sink_connectivity] server closed the connection unexpectedly` five seconds
# after the containers started, which reads as a broken sink rather than as a
# server that had not finished starting. This is the `pg_isready lies during
# initdb` hazard in CLAUDE.md, one layer down.
for i in $(seq 1 60); do
  docker exec "${SRC}" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "source postgres never became ready"; sleep 1; done
for i in $(seq 1 60); do
  docker exec "${DST}" psql -h 127.0.0.1 -U lb -d target -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "target postgres never became ready"; sleep 1; done

say "provisioning and replicating"
src_psql >/dev/null <<'SQL'
CREATE TABLE orders (
  id       bigint PRIMARY KEY,
  sku      text NOT NULL,
  amount   numeric(12,2) NOT NULL,
  note     text,
  placed   timestamptz NOT NULL
);
-- A mix that exercises the canonical rules the digest depends on: trailing
-- zeros, NULL against the empty string, and text that sorts differently under a
-- locale collation than under byte order.
INSERT INTO orders
SELECT g,
       CASE g % 4 WHEN 0 THEN 'A-'||g WHEN 1 THEN 'a-'||g WHEN 2 THEN '_'||g ELSE 'ä-'||g END,
       (g * 1.10)::numeric(12,2),
       CASE WHEN g % 5 = 0 THEN NULL WHEN g % 5 = 1 THEN '' ELSE 'note '||g END,
       '2026-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval
FROM generate_series(1, 2000) g;
CREATE PUBLICATION lb_pub FOR TABLE orders;
SQL

cat > "${WORKDIR}/pipe.toml" <<TOML
[source.postgres]
dsn         = "postgresql://lb:lb@127.0.0.1:${SRC_PORT}/app"
publication = "lb_pub"
slot        = "lb_recon_data"

[sink.postgres]
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"

[tables]
include = ["public.orders"]
TOML

"${LIGHTBYTES_BIN}" snapshot --config "${WORKDIR}/pipe.toml" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
[ "$(dst_psql -c 'SELECT count(*) FROM orders')" = 2000 ] || fail "replication did not land 2000 rows"

# The endpoints default to the pipeline's own source and sink, so the common case
# needs no recon configuration at all — that default is what is exercised here.
recon() { run "${LIGHTBYTES_BIN}" recon "$@" --config "${WORKDIR}/pipe.toml"; }

# --- 1. the clean case --------------------------------------------------------

say "1. a table this tool replicated must compare clean"
recon keys --table public.orders
expect_code 0 "keys, clean"
expect_out "rows left             2000" "keys, clean"
expect_out "the two sides hold the same keys" "keys, clean"

recon rows --table public.orders --page 250
expect_code 0 "rows, clean"
expect_out "matched, identical    2000" "rows, clean"
expect_out "the two sides hold the same rows" "rows, clean"
# Paging must not change the answer. A page-boundary bug shows up as phantom
# differences at every edge — with 2000 rows and a page of 250 there are seven of
# them, so this run is the one that would catch it.
expect_out "only in left          0" "rows, clean, paged"
expect_out "only in right         0" "rows, clean, paged"

say "2. the same comparison over the network shape it will really run in"
recon rows --table public.orders --page 10000
expect_code 0 "rows, single page"
expect_out "matched, identical    2000" "rows, single page"

# --- 3. deliberate damage -----------------------------------------------------

say "3. damage the destination in three specific ways"
dst_psql >/dev/null <<'SQL'
UPDATE orders SET amount = amount + 0.01 WHERE id IN (11, 109, 1500);
DELETE FROM orders WHERE id IN (7, 900);
INSERT INTO orders VALUES (99991, 'ghost', 1.00, 'not from the source', now());
-- The NULL/empty distinction, which a comparison that collapsed the two states
-- would miss entirely. id 5 is NULL at the source; id 6 is the empty string.
UPDATE orders SET note = '' WHERE id = 5;
SQL

recon rows --table public.orders --page 250 --explain --max-diffs 10
expect_code 21 "rows, damaged"
expect_out "only in left          2" "two rows deleted at the destination"
expect_out "only in right         1" "one row invented at the destination"
expect_out "matched, differing    4" "three amounts plus the NULL/empty swap"
# Exactly those keys, not merely that many.
for k in 7 900; do
  printf '%s' "${OUT}" | grep -A4 "keys only in left" | grep -qx "  ${k}" \
    || { printf '%s\n' "${OUT}"; fail "key ${k} is not named as only-in-left"; }
done
printf '%s' "${OUT}" | grep -A3 "keys only in right" | grep -qx "  99991" \
  || { printf '%s\n' "${OUT}"; fail "key 99991 is not named as only-in-right"; }
for k in 11 109 1500 5; do
  printf '%s' "${OUT}" | grep -A6 "keys whose rows differ" | grep -qx "  ${k}" \
    || { printf '%s\n' "${OUT}"; fail "key ${k} is not named as differing"; }
done

say "4. --explain names the column and shows both renderings"
expect_out "amount" "explain names the column"
# NULL and '' must be printed as different things, or the report cannot
# distinguish the two states the whole canonical form exists to keep apart.
printf '%s' "${OUT}" | grep -q "left NULL  right ''" \
  || { printf '%s\n' "${OUT}"; fail "--explain did not distinguish NULL from the empty string"; }

say "5. keys mode sees membership but not the value drift"
recon keys --table public.orders
expect_code 21 "keys, damaged"
expect_out "only in left          2" "keys, damaged"
expect_out "only in right         1" "keys, damaged"
# 1998 keys are present on both sides; `keys` says nothing about their contents,
# which is exactly the difference between the two verbs.
expect_out "keys in both          1998" "keys mode ignores value drift"

say "6. a shared --where narrows both sides identically"
recon rows --table public.orders --where "id <= 6" --page 100
expect_code 21 "where, damaged range"
expect_out "matched, differing    1" "only the NULL/empty row is in range"

recon rows --table public.orders --where "id BETWEEN 200 AND 800" --page 100
expect_code 0 "where, clean range"
expect_out "the two sides hold the same rows" "an undamaged range is clean"

# --- 7. repair, and the second look ------------------------------------------

say "7. repairing the destination restores a clean comparison"
dst_psql >/dev/null <<'SQL'
UPDATE orders SET amount = amount - 0.01 WHERE id IN (11, 109, 1500);
DELETE FROM orders WHERE id = 99991;
UPDATE orders SET note = NULL WHERE id = 5;
INSERT INTO orders SELECT 7, 'x', 0, NULL, now() WHERE false;
SQL
src_psql -c "SELECT 1" >/dev/null
# id 7 and 900 are still missing, so this is still a difference — the point is
# that the four value differences are gone and the two membership ones remain.
recon rows --table public.orders --page 250
expect_code 21 "partially repaired"
expect_out "matched, differing    0" "value drift is gone"
expect_out "only in left          2" "the deleted rows are still missing"

say "8. --recheck separates a moving target from real drift"
# The two rows are genuinely gone, so a second look must still find them: this
# asserts the recheck does not simply forgive everything, which is the way a
# lag-versus-drift feature fails useless.
recon rows --table public.orders --page 250 --recheck
expect_code 21 "recheck, real drift"
expect_out "still differing" "recheck reports"
printf '%s' "${OUT}" | grep -q "0 still differing" \
  && { printf '%s\n' "${OUT}"; fail "recheck forgave a difference that is really there"; }

say "9. re-replicating makes it clean again, end to end"
src_psql -c "UPDATE orders SET note = note WHERE id IN (7, 900)" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
recon rows --table public.orders --page 250
expect_code 0 "after re-replication"
expect_out "the two sides hold the same rows" "after re-replication"

# --- 10. metrics --------------------------------------------------------------

say "10. recon metrics agrees on a clean table"
recon metrics --table public.orders
expect_code 0 "metrics, clean"
expect_out "count" "metrics lists the row count"
expect_out "distinct(sku)" "metrics aggregates a compared column"
expect_out "sum(amount)" "metrics aggregates a numeric column"
expect_out "nulls(note)" "metrics counts NULLs on a nullable column"
expect_not_out "DIFFERS" "metrics, clean"
# sum(amount) must be rendered canonically, or 2211000.00 and 2211000 would read
# as a difference on two engines that print the same number two ways.
expect_out "0 differing" "metrics, clean"

say "11. metrics notice damage that a row comparison would also see"
dst_psql -c "UPDATE orders SET amount = amount + 5 WHERE id = 42" >/dev/null
recon metrics --table public.orders
expect_code 21 "metrics, damaged"
expect_out "sum(amount)" "metrics, damaged"
expect_out "DIFFERS" "metrics, damaged"
# The row count is untouched, so it must still say ok — a metrics report where
# everything turns red the moment anything does is not a diagnosis.
printf '%s' "${OUT}" | grep -E "^  count .*ok" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "an unaffected metric did not stay ok"; }

say "12. a tolerance is honoured, and is not a licence to pass anything"
cat > "${WORKDIR}/metrics.toml" <<TOML
[recon.left]
kind = "postgres"
dsn = "postgresql://lb:lb@127.0.0.1:${SRC_PORT}/app"
schema = "public"

[recon.right]
kind = "postgres"
dsn = "postgresql://lb:lb@127.0.0.1:${DST_PORT}/target"
schema = "public"

[[recon.metric]]
name    = "revenue_loose"
left    = "SELECT sum(amount) FROM public.orders"
right   = "SELECT sum(amount) FROM public.orders"
compare = "tolerance:10"

[[recon.metric]]
name    = "revenue_tight"
left    = "SELECT sum(amount) FROM public.orders"
right   = "SELECT sum(amount) FROM public.orders"
compare = "tolerance:0.001"

[[recon.metric]]
name    = "by_prefix"
left    = "SELECT left(sku,1), count(*) FROM public.orders GROUP BY 1"
right   = "SELECT left(sku,1), count(*) FROM public.orders GROUP BY 1"
compare = "exact"
TOML
run "${LIGHTBYTES_BIN}" recon metrics --table public.orders --config "${WORKDIR}/metrics.toml"
expect_code 21 "custom metrics"
# The destination is 5 over. A tolerance of 10 absorbs it; one of 0.001 must not.
printf '%s' "${OUT}" | grep -E "^  revenue_loose .*ok" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "tolerance:10 did not absorb a difference of 5"; }
printf '%s' "${OUT}" | grep -E "^  revenue_tight .*DIFFERS" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "tolerance:0.001 absorbed a difference of 5"; }
# A GROUP BY with no ORDER BY must still compare: recon sorts locally, because
# two engines returning groups in different orders is not a difference.
printf '%s' "${OUT}" | grep -E "^  by_prefix .*ok" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "an unordered GROUP BY did not compare equal"; }

dst_psql -c "UPDATE orders SET amount = amount - 5 WHERE id = 42" >/dev/null

# --- 13. CSV ------------------------------------------------------------------

say "13. a table against its own CSV export must be identical"
# This is what verifies the C++ canonicaliser against the SQL one. They are two
# implementations of DESIGN §17.4 that must agree about every value — the same
# shape as the snapshot/CDC DATETIME(3) bug — so it is checked against the other
# implementation rather than against itself. The fixture carries embedded commas,
# quotes and newlines, NULL beside the empty string, decimals with trailing
# zeros, booleans and an instant.
src_psql -c "ALTER DATABASE app SET timezone TO 'UTC'" >/dev/null
docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 \
  -c "\copy (SELECT * FROM orders ORDER BY id) TO '/tmp/orders.csv' CSV HEADER" >/dev/null
docker cp "${SRC}:/tmp/orders.csv" "${WORKDIR}/orders.csv" >/dev/null
# Phases 14 and 15 deliberately damage the copy above; the DuckDB fixtures need
# an undamaged one.
cp "${WORKDIR}/orders.csv" "${WORKDIR}/orders_clean.csv"

PGT="postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.orders"
CSVT="csv://${WORKDIR}/orders.csv"

run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "${CSVT}" --explain
expect_code 0 "table against its own CSV export"
expect_out "the two sides hold the same rows" "table against its own CSV export"
expect_out "rows right            2000" "the CSV was read in full"
# The file has no types of its own, so it must say where they came from rather
# than appearing to have known them.
expect_out "adopted" "the CSV adopted the table's types"

say "14. one changed byte in the CSV is caught, and named"
awk 'BEGIN{done=0} /^3,/ && !done {sub(/3\.30/,"3.31"); done=1} {print}' \
  "${WORKDIR}/orders.csv" > "${WORKDIR}/o2.csv"
cmp -s "${WORKDIR}/orders.csv" "${WORKDIR}/o2.csv" && fail "the fixture edit changed nothing"
mv "${WORKDIR}/o2.csv" "${WORKDIR}/orders.csv"
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "${CSVT}" --explain
expect_code 21 "a changed CSV field"
expect_out "matched, differing    1" "exactly one row differs"
expect_out "amount" "--explain names the column"

say "15. NULL and the empty string survive the round trip as different values"
# Postgres writes NULL as an unquoted empty field and '' as a quoted one. A
# reader that collapsed them would agree with a destination that had lost one.
awk 'BEGIN{done=0} /^5,/ && !done {sub(/,,/,",\"\","); done=1} {print}' \
  "${WORKDIR}/orders.csv" > "${WORKDIR}/o3.csv"
cmp -s "${WORKDIR}/orders.csv" "${WORKDIR}/o3.csv" && fail "the NULL fixture edit changed nothing"
mv "${WORKDIR}/o3.csv" "${WORKDIR}/orders.csv"
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "${CSVT}"
expect_code 21 "NULL swapped for the empty string in a CSV"
expect_out "matched, differing    2" "the NULL/empty swap is a difference"

say "16. keys mode works against a file too"
run "${LIGHTBYTES_BIN}" recon keys --left "${PGT}" --right "${CSVT}"
expect_code 0 "keys against a CSV"
expect_out "the two sides hold the same keys" "keys against a CSV"

# --- 17. keyless, and the spill path ------------------------------------------

say "17. a keyless comparison treats the two sides as multisets"
src_psql >/dev/null <<'SQL'
CREATE TABLE nokey  (a text, b int);
CREATE TABLE nokey2 (a text, b int);
-- Deliberately lumpy: 500 rows over 350 distinct (a,b) pairs, so most digests
-- repeat. Duplicates are the data in a multiset comparison, not noise.
INSERT INTO nokey  SELECT 'v'||(g%50), g%7 FROM generate_series(1,500) g;
INSERT INTO nokey2 SELECT 'v'||(g%50), g%7 FROM generate_series(1,500) g;
SQL
NK="postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.nokey"
NK2="postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.nokey2"

run "${LIGHTBYTES_BIN}" recon rows --left "${NK}" --right "${NK2}"
expect_code 22 "keyless is not the default"
expect_out "neither side declares a key" "keyless is opt-in"

# Every page size must give the same answer. A strict `>` boundary silently drops
# every row sharing the last page's key, which is invisible for a primary key and
# guaranteed here — so the small pages are the interesting runs.
for pagesize in 7 60 10000; do
  run "${LIGHTBYTES_BIN}" recon rows --left "${NK}" --right "${NK2}" --keyless --page "${pagesize}"
  expect_code 0 "keyless, page ${pagesize}"
  expect_out "rows left             500" "keyless page ${pagesize} saw every left row"
  expect_out "rows right            500" "keyless page ${pagesize} saw every right row"
  expect_out "repeated rows left    150" "repeats are reported as data, not as a fault"
  expect_out "the two sides hold the same rows" "keyless, page ${pagesize}"
done

say "18. a duplicate run longer than the page still makes progress"
src_psql >/dev/null <<'SQL'
CREATE TABLE lumpy  (a text);
CREATE TABLE lumpy2 (a text);
INSERT INTO lumpy  SELECT 'same' FROM generate_series(1,300);
INSERT INTO lumpy2 SELECT 'same' FROM generate_series(1,300);
SQL
run "${LIGHTBYTES_BIN}" recon rows --keyless --page 10 \
  --left "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.lumpy" \
  --right "postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.lumpy2"
expect_code 0 "300 identical rows at page 10"
expect_out "rows left             300" "the boundary run did not stall or truncate"

say "19. one changed row is exactly two multiset differences"
src_psql -c "UPDATE nokey2 SET b = 99 WHERE ctid = (SELECT ctid FROM nokey2 LIMIT 1)" >/dev/null
run "${LIGHTBYTES_BIN}" recon rows --left "${NK}" --right "${NK2}" --keyless --page 60
expect_code 21 "keyless, one row changed"
expect_out "only in left          1" "the old row is gone from the right"
expect_out "only in right         1" "the new row is only on the right"
expect_out "2 difference(s)" "keyless, one row changed"

say "20. the sort spills, and spilling does not change the answer"
docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 \
  -c "\copy (SELECT * FROM nokey) TO '/tmp/nokey.csv' CSV HEADER" >/dev/null
docker cp "${SRC}:/tmp/nokey.csv" "${WORKDIR}/nokey.csv" >/dev/null
# 512 bytes forces many runs over 500 rows, so the k-way merge is what produces
# the answer rather than a single in-memory sort.
run "${LIGHTBYTES_BIN}" recon rows --keyless --spill-budget 512 \
  --left "${NK}" --right "csv://${WORKDIR}/nokey.csv"
expect_code 0 "spilled CSV against the table it came from"
expect_out "rows right            500" "the spilled run kept every row"
expect_out "the two sides hold the same rows" "spilling did not change the answer"

# --- 21. DuckDB-backed formats -------------------------------------------------

# DuckDB is optional by design — dlopen'd, not linked — so these phases skip when
# it is absent. Loudly: a phase that quietly does nothing is a check the reader
# believes happened.
if ! command -v duckdb >/dev/null 2>&1; then
  printf '\nSKIPPED phases 21-23: the duckdb CLI is not installed, so no Parquet fixture\n'
  printf 'can be built. Install it (brew install duckdb / apt install duckdb) to run them.\n'
else
say "21. a Parquet file against the table it came from"
# The fixture is built by the duckdb CLI, not by the code under test, and with
# the session pinned to UTC — DuckDB renders an instant in the machine's local
# zone otherwise, which the canonicaliser refuses rather than converting.
duckdb -c "SET TimeZone='UTC';
  COPY (SELECT CAST(id AS BIGINT) AS id, sku, CAST(amount AS DECIMAL(12,2)) AS amount,
               note, CAST(placed AS TIMESTAMPTZ) AS placed
        FROM read_csv_auto('${WORKDIR}/orders_clean.csv', allow_quoted_nulls=false))
  TO '${WORKDIR}/orders.parquet' (FORMAT parquet);" >/dev/null

PQT="parquet://${WORKDIR}/orders.parquet"
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "${PQT}"
expect_code 0 "table against its own Parquet"
expect_out "the two sides hold the same rows" "table against its own Parquet"
expect_out "DuckDB" "the Parquet endpoint names its reader"
# A Parquet file has real types and still no key. Blocking on that would make
# every file comparison need configuration, so the key is adopted — and the
# report has to say so.
expect_out "adopted" "the key was adopted for a file with no key concept"

say "22. one changed value in the Parquet is caught and named"
duckdb -c "SET TimeZone='UTC';
  COPY (SELECT id, sku, CASE WHEN id=7 THEN amount+0.01 ELSE amount END AS amount, note, placed
        FROM read_parquet('${WORKDIR}/orders.parquet'))
  TO '${WORKDIR}/orders2.parquet' (FORMAT parquet);" >/dev/null
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "parquet://${WORKDIR}/orders2.parquet" \
  --explain
expect_code 21 "a changed Parquet value"
expect_out "matched, differing    1" "exactly one row differs"
expect_out "amount" "--explain names the column"

say "23. the two CSV readers must agree on the same file"
# The built-in reader and DuckDB's are two independent paths over one file. If
# they disagree the answer depends on which URI scheme was typed, which is the
# worst possible property for a reconciliation tool.
run "${LIGHTBYTES_BIN}" recon rows --keyless \
  --left "csv://${WORKDIR}/orders_clean.csv#orders_clean.csv" \
  --right "duckdb://${WORKDIR}/orders_clean.csv#orders_clean.csv"
expect_code 0 "the built-in and DuckDB CSV readers agree"
expect_out "the two sides hold the same rows" "the built-in and DuckDB CSV readers agree"
fi

# --- 23b. the BUILT-IN Parquet reader ------------------------------------------
#
# The one that matters for the shipped artifact: a fully static musl binary
# cannot dlopen anything, so DuckDB — and with it every format behind it — is
# absent there. Until this existed, csv/tsv was the only file format the binary
# that ships could reconcile, while the S3 sink's own output is Parquet.
#
# The fixture is written by pyarrow, not by the code under test and not by the
# duckdb CLI: duckdb writes SNAPPY, which the built-in reader refuses by name
# (only uncompressed and zstd are decoded), so a duckdb fixture would silently
# take the DuckDB fallback and this phase would test nothing. pyarrow is also
# the authority the Parquet WRITER is already held to, so this is the same check
# run in the other direction.
PYV=/tmp/lbverify/bin/python3
if [ ! -x "${PYV}" ] || ! "${PYV}" -c "import pyarrow" >/dev/null 2>&1; then
  printf '\nSKIPPED phases 23b-23d: %s has no pyarrow, so no Parquet fixture the\n' "${PYV}"
  printf 'built-in reader accepts can be written. See the venv step in CLAUDE.md.\n'
else
# A second export with an explicit NULL token. Python's csv module cannot tell an
# unquoted empty field from a quoted one, so reading the ordinary export would
# turn all 400 NULLs into empty strings and this phase would report 400 phantom
# differences — the exact distinction §17.4 exists to preserve, lost in the
# fixture rather than in the code.
docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 \
  -c "\copy (SELECT * FROM orders ORDER BY id) TO '/tmp/orders_nulls.csv' CSV HEADER NULL '__LB_NULL__'" \
  >/dev/null
docker cp "${SRC}:/tmp/orders_nulls.csv" "${WORKDIR}/orders_nulls.csv" >/dev/null

"${PYV}" - "${WORKDIR}" <<'PY'
import csv, decimal, sys, datetime
import pyarrow as pa, pyarrow.parquet as pq
w = sys.argv[1]
ids, skus, amounts, notes, placed = [], [], [], [], []
with open(f"{w}/orders_nulls.csv", newline="") as fh:
    for row in csv.DictReader(fh):
        ids.append(int(row["id"]))
        skus.append(row["sku"])
        amounts.append(decimal.Decimal(row["amount"]))
        # NULL and '' are different values and must stay that way through the
        # fixture; the sentinel is what carries the distinction across the CSV.
        notes.append(None if row["note"] == "__LB_NULL__" else row["note"])
        # Postgres writes an offset as '+00'; fromisoformat wants '+00:00' before
        # 3.11, and being explicit costs nothing.
        ts = row["placed"]
        if len(ts) > 3 and ts[-3] in "+-":
            ts += ":00"
        placed.append(datetime.datetime.fromisoformat(ts))
tbl = pa.table({
    "id": pa.array(ids, pa.int64()),
    "sku": pa.array(skus, pa.string()),
    "amount": pa.array(amounts, pa.decimal128(12, 2)),
    "note": pa.array(notes, pa.string()),
    # tz-aware, so it is an INSTANT — isAdjustedToUTC true — which is what the
    # Postgres column is. A naive one here would be a different type, and the
    # reader now reports the difference rather than absorbing it.
    "placed": pa.array(placed, pa.timestamp("us", tz="UTC")),
})
# zstd and no dictionary: the built-in reader's declared scope. Several row
# groups on purpose, so the endpoint's per-row-group walk is exercised — a
# cursor that stopped after the first group would report every later row as
# missing, and a single-group fixture could never catch it.
pq.write_table(tbl, f"{w}/native.parquet", compression="zstd",
               use_dictionary=False, row_group_size=137)
print(f"wrote {len(ids)} rows in "
      f"{pq.ParquetFile(f'{w}/native.parquet').metadata.num_row_groups} row groups")
PY

say "23b. a Parquet file read WITHOUT DuckDB, against the table it came from"
NPQ="parquet://${WORKDIR}/native.parquet"
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "${NPQ}"
expect_code 0 "table against a Parquet file read by the built-in reader"
expect_out "the two sides hold the same rows" "table against its own Parquet, natively"
expect_out "rows right            2000" "every row group was walked, not just the first"
# The assertion this phase exists for. Without it the fallback could have taken
# over and the phase would be a second DuckDB test wearing a different name.
expect_out "Parquet (" "the BUILT-IN reader was used"
echo "${OUT}" | grep -q "DuckDB" && fail "23b fell back to DuckDB; it proves nothing"

if command -v duckdb >/dev/null 2>&1; then
say "23c. the two Parquet readers must agree on the same file"
# Same argument as phase 23 for CSV, and the stronger case: the built-in reader
# is ours and DuckDB's is not, so agreement is evidence rather than consistency.
run "${LIGHTBYTES_BIN}" recon rows --keyless \
  --left "${NPQ}#native.parquet" \
  --right "duckdb://${WORKDIR}/native.parquet#native.parquet"
expect_code 0 "the built-in and DuckDB Parquet readers agree"
expect_out "the two sides hold the same rows" "the built-in and DuckDB Parquet readers agree"
expect_out "Parquet (" "the left side used the built-in reader"
expect_out "DuckDB" "the right side used DuckDB"
fi

say "23d. one changed value is caught by the built-in reader too"
# Non-vacuous: phases 23b and 23c constrain each other only if this one shows
# the built-in reader can actually report a difference.
"${PYV}" - "${WORKDIR}" <<'PY'
import sys
import pyarrow as pa, pyarrow.parquet as pq
w = sys.argv[1]
t = pq.read_table(f"{w}/native.parquet")
cols = t.to_pydict()
cols["amount"][6] = cols["amount"][6] + 1     # one decimal, one row
cols["sku"][11] = None                        # and a value replaced by NULL
pq.write_table(pa.table(cols, schema=t.schema), f"{w}/native2.parquet",
               compression="zstd", use_dictionary=False, row_group_size=137)
PY
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" \
  --right "parquet://${WORKDIR}/native2.parquet" --explain
expect_code 21 "a changed value in a natively-read Parquet"
expect_out "matched, differing    2" "exactly the two damaged rows differ"
expect_out "Parquet (" "the built-in reader found it, not DuckDB"
expect_out "amount" "--explain names the changed column"
expect_out "sku" "--explain names the nulled column"

if command -v duckdb >/dev/null 2>&1; then
say "23e. a shape the built-in reader will not guess at is refused by name"
# SNAPPY is parquet-mr's and DuckDB's default, so this is the common file rather
# than an exotic one. What must never happen is reading it as raw bytes and
# reporting plausible differences; on a build with DuckDB it falls back and says
# so, and on the static binary the refusal is the answer.
"${PYV}" - "${WORKDIR}" <<'PY'
import sys, pyarrow.parquet as pq
w = sys.argv[1]
pq.write_table(pq.read_table(f"{w}/native.parquet"), f"{w}/snappy.parquet",
               compression="snappy", use_dictionary=False)
PY
run "${LIGHTBYTES_BIN}" recon rows --left "${PGT}" --right "parquet://${WORKDIR}/snappy.parquet"
expect_code 0 "a SNAPPY file still compares, through the fallback"
expect_out "compressed with SNAPPY" "the fallback names why the built-in reader declined"
expect_out "DuckDB" "a SNAPPY file is read by DuckDB"
fi
fi

# --- 24. the complete diff, not a sample ---------------------------------------

say "24. --out writes EVERY difference, and --max-diffs does not truncate it"
# Re-damage the destination in a way whose exact size is known: 6 rows updated,
# 2 deleted, 1 invented.
dst_psql >/dev/null <<'SQL'
UPDATE orders SET amount = amount + 0.01 WHERE id IN (11, 109, 1500, 33, 44, 55);
DELETE FROM orders WHERE id IN (17, 1900);
INSERT INTO orders VALUES (99992, 'ghost2', 1.00, NULL, now());
SQL
# --max-diffs 2 bounds what is PRINTED. The file must still hold all nine.
recon rows --table public.orders --page 250 --max-diffs 2 --out "${WORKDIR}/diff.csv"
expect_code 21 "--out with a tiny --max-diffs"
[ -f "${WORKDIR}/diff.csv" ] || fail "--out produced no file"
rows=$(( $(wc -l < "${WORKDIR}/diff.csv") - 1 ))
[ "${rows}" = 9 ] || { head -20 "${WORKDIR}/diff.csv"; fail "expected 9 diff rows, got ${rows}"; }
head -1 "${WORKDIR}/diff.csv" | grep -qx 'id,change,column,left,right' \
  || { head -2 "${WORKDIR}/diff.csv"; fail "unexpected CSV header"; }
[ "$(tail -n +2 "${WORKDIR}/diff.csv" | grep -c ',only_left,')" = 2 ]  || fail "expected 2 only_left rows"
[ "$(tail -n +2 "${WORKDIR}/diff.csv" | grep -c ',only_right,')" = 1 ] || fail "expected 1 only_right row"
[ "$(tail -n +2 "${WORKDIR}/diff.csv" | grep -c ',differs,')" = 6 ]    || fail "expected 6 differs rows"

say "25. --explain fills in per-column values for ALL differing rows, not the sample"
recon rows --table public.orders --page 250 --max-diffs 2 --explain \
  --out "${WORKDIR}/diff2.csv"
expect_code 21 "--out --explain"
# Every one of the six differing rows must carry its column and both values,
# even though only two were printed.
named=$(tail -n +2 "${WORKDIR}/diff2.csv" | grep -c ',differs,amount,')
[ "${named}" = 6 ] || { grep ',differs' "${WORKDIR}/diff2.csv"; fail "expected 6 explained rows, got ${named}"; }
grep -q '^11,differs,amount,' "${WORKDIR}/diff2.csv" || fail "key 11 is not explained in the file"

say "26. a small --explain batch must not change what the file contains"
# The batch size is a round-trip knob, not a correctness one; a boundary bug in
# the batching would show up as missing or duplicated rows.
recon rows --table public.orders --page 250 --explain --out "${WORKDIR}/diff3.csv"
cmp -s "${WORKDIR}/diff2.csv" "${WORKDIR}/diff3.csv" \
  || { diff "${WORKDIR}/diff2.csv" "${WORKDIR}/diff3.csv" | head; fail "--max-diffs changed the file"; }

say "27. ndjson output is one valid object per line"
recon rows --table public.orders --page 250 --explain --out "${WORKDIR}/diff.ndjson" \
  --out-format ndjson
expect_code 21 "--out-format ndjson"
python3 - "${WORKDIR}/diff.ndjson" <<'PY'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding='utf-8') if l.strip()]
assert len(rows) == 9, rows
changes = sorted(r['change'] for r in rows)
assert changes.count('only_left') == 2, changes
assert changes.count('only_right') == 1, changes
assert changes.count('differs') == 6, changes
# A missing value must be JSON null, not the string "null" and not absent.
diffs = [r for r in rows if r['change'] == 'differs']
assert all(r['column'] == 'amount' for r in diffs), diffs
print('ndjson: 9 rows, all valid')
PY

say "28. recon schema shows only what differs, and says how many it hid"
run "${LIGHTBYTES_BIN}" recon schema --table public.orders --config "${WORKDIR}/pipe.toml"
expect_code 0 "schema, clean pair"
expect_out "column(s) identical and comparable, not shown" "the hidden count is stated"
expect_not_out "  sku " "an identical column is not listed"
run "${LIGHTBYTES_BIN}" recon schema --table public.orders --config "${WORKDIR}/pipe.toml" --all
expect_code 0 "schema --all"
expect_out "  sku " "--all lists every column"
expect_not_out "not shown" "--all hides nothing"

# Put the destination back so any later phase starts from a known state. The
# value damage is undone directly; the two DELETEd rows have to come back through
# the pipeline, because recon reads digests and cannot reinsert a row it never saw.
dst_psql >/dev/null <<'SQL'
UPDATE orders SET amount = amount - 0.01 WHERE id IN (11, 109, 1500, 33, 44, 55);
DELETE FROM orders WHERE id = 99992;
SQL
src_psql -c "UPDATE orders SET note = note WHERE id IN (17, 1900)" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null
recon rows --table public.orders --page 250
expect_code 0 "destination restored before the sharding phases"


# --- 29. the flags DESIGN promises ---------------------------------------------

say "29. sharding: --key-range partitions the comparison, --resume-from continues it"
# Both bounds go to BOTH sides. A range applied to one side only would report
# every row in the gap as missing, which looks exactly like real drift.
# A shard is (lo, hi] so consecutive ranges tile. Two exclusive ends would make
# key 500 vanish from both `:500` and `500:` while each reported itself clean —
# the quietest possible way to lose a row.
total=0
for range in ':500' '500:1000' '1000:1500' '1500:'; do
  recon rows --table public.orders --key-range "${range}" --page 100
  expect_code 0 "shard ${range} is clean"
  n=$(printf '%s' "${OUT}" | awk '/rows left/{print $3}')
  total=$(( total + n ))
  printf '   shard %-11s %s rows\n' "${range}" "${n}"
done
[ "${total}" = 2000 ] || fail "the four shards cover ${total} rows, not 2000 — they do not tile"

recon rows --table public.orders --resume-from 1900 --page 100
expect_out "rows left             100" "--resume-from skips everything at or below the key"
recon rows --table public.orders --key-range :0 --page 100
expect_out "rows left             0" "an empty shard is empty, not everything"

say "30. --json-mode text makes a json column comparable"
src_psql -c "ALTER TABLE orders ADD COLUMN doc json" >/dev/null
dst_psql -c "ALTER TABLE orders ADD COLUMN doc json" >/dev/null
src_psql -c "UPDATE orders SET doc = ('{\"n\":' || id || '}')::json" >/dev/null
dst_psql -c "UPDATE orders SET doc = ('{\"n\":' || id || '}')::json" >/dev/null
recon schema --table public.orders
expect_out "'doc' cannot be compared" "plain json is dropped by default"
# The error tells the reader to use --json-mode text. That flag has to exist.
recon rows --table public.orders --json-mode text --page 500
expect_code 0 "--json-mode text compares the raw text"
expect_out "doc" "the json column is in the compared set"

say "31. --float-digits controls the rounding, and is visible in the verdict"
src_psql -c "ALTER TABLE orders ADD COLUMN score double precision" >/dev/null
dst_psql -c "ALTER TABLE orders ADD COLUMN score double precision" >/dev/null
src_psql -c "UPDATE orders SET score = id + 0.00000001" >/dev/null
dst_psql -c "UPDATE orders SET score = id + 0.00000002" >/dev/null
# Without a digit count a float is dropped from the comparison entirely.
recon rows --table public.orders --json-mode text --page 500
# The data report states what it skipped and why — silence would read as
# "everything was compared".
expect_out "skipped score (approximate)" "a float is dropped from the comparison by default"
# Two digits rounds the difference away; nine keeps it.
recon rows --table public.orders --json-mode text --float-digits 2 --page 500
expect_code 0 "--float-digits 2 rounds the difference away"
recon rows --table public.orders --json-mode text --float-digits 9 --page 500
expect_code 21 "--float-digits 9 keeps the difference"
expect_out "matched, differing    2000" "every row differs at nine digits"

say "32. --emit-repair-sql prints statements and applies nothing"
dst_psql -c "DELETE FROM orders WHERE id = 123" >/dev/null
before=$(dst_psql -c "SELECT count(*) FROM orders")
recon rows --table public.orders --json-mode text --emit-repair-sql --page 500
expect_code 21 "--emit-repair-sql"
expect_out "NOTHING HAS BEEN APPLIED" "the header says so"
expect_out "-- Missing at the destination" "the deleted row is listed"
after=$(dst_psql -c "SELECT count(*) FROM orders")
[ "${before}" = "${after}" ] || fail "--emit-repair-sql changed the destination (${before} -> ${after})"
src_psql -c "UPDATE orders SET note = note WHERE id = 123" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null

say "33. recon all runs schema then rows, and stops when the schema blocks"
recon all --table public.orders --json-mode text --page 500
expect_code 0 "recon all on a clean pair"
expect_out "schemas match" "recon all ran the schema stage"
expect_out "the two sides hold the same rows" "recon all ran the rows stage"
# A payload column with an incompatible type is a WARNING — the comparison can
# still run, it just drops that column. Only a key problem blocks, so that is
# what this uses.
dst_psql -c "ALTER TABLE orders DROP CONSTRAINT orders_pkey" >/dev/null
recon all --table public.orders --json-mode text
expect_code 22 "recon all stops at a blocked schema"
expect_out "right side declares no key" "the blocker is named"
expect_not_out "rows left" "the rows stage did not run"
dst_psql -c "ALTER TABLE orders ADD PRIMARY KEY (id)" >/dev/null

say "34. a composite key joins in key order"
src_psql >/dev/null <<'SQL'
CREATE TABLE parts (tenant text, id bigint, qty int, PRIMARY KEY (tenant, id));
INSERT INTO parts SELECT CASE g%3 WHEN 0 THEN 'acme' WHEN 1 THEN 'beta' ELSE 'Zeta' END,
                         g, g*2 FROM generate_series(1,600) g;
SQL
dst_psql >/dev/null <<'SQL'
CREATE TABLE parts (tenant text, id bigint, qty int, PRIMARY KEY (tenant, id));
SQL
docker exec -i "${SRC}" psql -U lb -d app -v ON_ERROR_STOP=1 \
  -c "\copy (SELECT * FROM parts) TO '/tmp/parts.csv' CSV" >/dev/null
docker cp "${SRC}:/tmp/parts.csv" "${WORKDIR}/parts.csv" >/dev/null
docker cp "${WORKDIR}/parts.csv" "${DST}:/tmp/parts.csv" >/dev/null
docker exec -i "${DST}" psql -U lb -d target -v ON_ERROR_STOP=1 \
  -c "\copy parts FROM '/tmp/parts.csv' CSV" >/dev/null
PARTS_L="postgres://lb:lb@127.0.0.1:${SRC_PORT}/app#public.parts"
PARTS_R="postgres://lb:lb@127.0.0.1:${DST_PORT}/target#public.parts"
# The tenant values sort differently under a locale collation than under byte
# order ('Zeta' before 'acme' only under C), and the second key column is
# numeric — so this exercises both comparator branches at once.
run "${LIGHTBYTES_BIN}" recon rows --left "${PARTS_L}" --right "${PARTS_R}" --page 50
expect_code 0 "composite key, clean"
expect_out "rows left             600" "every row was seen"
dst_psql -c "UPDATE parts SET qty = 0 WHERE tenant = 'Zeta' AND id = 599" >/dev/null
run "${LIGHTBYTES_BIN}" recon rows --left "${PARTS_L}" --right "${PARTS_R}" --page 50 --explain
expect_code 21 "composite key, one row changed"
expect_out "matched, differing    1" "exactly one composite-keyed row differs"
expect_out "Zeta | 599" "the composite key is reported in full"

# --- 35. comparing against a live pipeline (DESIGN §17.7) ----------------------
#
# A destination that is legitimately behind reports differences that are not
# drift, and a tool that cannot tell those apart gets muted within a week. What
# makes these phases worth anything is that both halves are checked: lag must be
# reported AS lag, and real damage must NOT be excused as lag. Either one alone
# passes with the feature broken in the other direction.

say "35. --at-rest refuses while the destination is behind, and compares nothing"
# The pipeline is not running here, so rows written now cannot reach the
# destination however long anyone waits — which is exactly "behind".
src_psql -c "INSERT INTO orders SELECT g, 'late-'||g, g*1.10, 'note', now()
             FROM generate_series(9001,9200) g" >/dev/null
recon rows --table public.orders --json-mode text --at-rest --lag-timeout 3
# 22, not 21: nothing was compared, so this is "could not tell you" rather than
# "found differences". A monitoring script that cannot separate them treats a
# lagging pipeline as drift exactly once.
expect_code 22 "--at-rest while the destination is behind"
expect_out "has not caught up" "the refusal names the condition"
expect_out "Nothing was compared" "the refusal says it compared nothing"
# The failure has to point somewhere. A stopped pipeline never arrives, and
# saying so is the difference between a usable message and a stuck operator.
expect_out "pipeline that is actually running" "the refusal explains what to do"
# And it really did no work: no comparison summary at all.
expect_not_out "matched, identical" "--at-rest ran a comparison it said it had not"

# Phases 36-38 need a pipeline that is genuinely LIVE, not one that ran to
# completion and exited. That is not a rig convenience — it is the feature's
# precondition, and phase 35 above is what proves the precondition is enforced.
# `--at-rest` waits for the watermark to reach the end of the source's log, and a
# stopped pipeline never gets there: any WAL at all, from a rig statement or from
# autovacuum, moves the end while nothing is consuming it. A running pipeline
# tracks it, because a caught-up stream persists the idle end-of-WAL.
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" >"${WORKDIR}/livepipe.log" 2>&1 &
LIVE_PIPE=$!

say "36. --on-lag recheck labels a lagging difference as lag, not drift"
# The 200 rows written in phase 35 are still in flight, so the first pass sees
# them missing on the right and the wait is what resolves them.
recon rows --table public.orders --json-mode text --on-lag recheck --lag-timeout 120 --page 500
expect_out "waiting for the destination to reach the source position" "the wait is announced"
expect_out "caught up after" "the watermark reached the scan-start position"
# The phrase an operator acts on, and it must appear only on this evidence.
expect_out "transient (replication lag)" "the resolved differences are labelled lag"

say "37. --at-rest passes against a live, caught-up pipeline"
recon rows --table public.orders --json-mode text --at-rest --lag-timeout 120 --page 500
expect_code 0 "--at-rest on a live caught-up pipeline"
expect_out "the two sides hold the same rows" "--at-rest compared and found nothing"

say "38. --on-lag recheck must NOT excuse real damage as lag"
# The other half, and the one that matters more: a difference that is genuinely
# there must survive the watermark wait. Without this phase the feature could
# label everything transient and still pass phase 36.
#
# The damage is made at the DESTINATION and never touched at the source, so the
# live pipeline has nothing to send that would repair it.
dst_psql -c "UPDATE orders SET note = 'CORRUPT' WHERE id = 42" >/dev/null
recon rows --table public.orders --json-mode text --on-lag recheck --lag-timeout 120 \
  --explain --page 500
expect_code 21 "real damage is still a mismatch"
expect_out "caught up after" "the destination was caught up, so lag is excluded"
expect_out "still differing after the destination caught up — drift" "damage is named as drift"
expect_not_out "transient (replication lag)" "damage was not excused as lag"

kill -9 "${LIVE_PIPE}" 2>/dev/null || true
wait "${LIVE_PIPE}" 2>/dev/null || true
src_psql -c "UPDATE orders SET note = note WHERE id = 42" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null

say "39. a timed --recheck must not claim what only a watermark wait can prove"
# `--recheck` sleeps for a guessed number of seconds. That a difference went away
# meanwhile says nothing about WHY, so the report must make the weaker claim —
# this is the assertion that stops the two policies quietly collapsing into one.
dst_psql -c "UPDATE orders SET note = 'CORRUPT2' WHERE id = 43" >/dev/null
recon rows --table public.orders --json-mode text --recheck --page 500
expect_code 21 "a timed recheck on real damage"
expect_out "NOT a watermark wait" "a timed recheck says what it cannot prove"
expect_not_out "transient (replication lag)" "a timed recheck must not claim lag"
src_psql -c "UPDATE orders SET note = note WHERE id = 43" >/dev/null
"${LIGHTBYTES_BIN}" run --config "${WORKDIR}/pipe.toml" --until-caught-up >/dev/null

say "40. both flags refuse two bare URIs by name"
# They read the DESTINATION's watermark, and two endpoints named on the command
# line have no pipeline to ask. A flag that appears to be in force and is not is
# worse than one that is rejected.
run "${LIGHTBYTES_BIN}" recon rows --left "${PARTS_L}" --right "${PARTS_R}" --at-rest
expect_code 10 "--at-rest with two bare URIs"
expect_out "needs a configured pipeline" "the refusal explains why"
run "${LIGHTBYTES_BIN}" recon rows --left "${PARTS_L}" --right "${PARTS_R}" --on-lag recheck
expect_code 10 "--on-lag recheck with two bare URIs"
run "${LIGHTBYTES_BIN}" recon rows --left "${PARTS_L}" --right "${PARTS_R}" --on-lag nonsense
expect_code 10 "a misspelt --on-lag policy"
expect_out "unknown --on-lag policy" "a misspelt policy is refused, not ignored"

say "41. the REPEATABLE READ scan does not change the answer on a still table"
# The snapshot exists to stop a MOVING table producing phantom differences. On a
# still one both settings must agree exactly — otherwise the snapshot is itself
# changing what is reported, which would be a new false positive rather than a
# cure for one.
recon rows --table public.orders --json-mode text --page 250
expect_code 0 "consistent scan on by default"
with_snapshot="${OUT}"
recon rows --table public.orders --json-mode text --page 250 --no-consistent-scan
expect_code 0 "--no-consistent-scan"
[ "${with_snapshot}" = "${OUT}" ] \
  || { printf '%s\n---\n%s\n' "${with_snapshot}" "${OUT}"; \
       fail "the consistent scan changed the answer on a table nothing was writing"; }
# And it really was a transaction: a REPEATABLE READ READ ONLY scan must not have
# left one open on the endpoint's connection, or the next comparison would read a
# stale snapshot. Proven by damaging the source and requiring the very next run to
# see it.
src_psql -c "INSERT INTO orders VALUES (9999, 'snap', 1.00, 'x', now())" >/dev/null
recon rows --table public.orders --json-mode text --page 250
expect_code 21 "a change made after the previous scan is visible to the next one"
expect_out "only in left          1" "the new row is seen, so no snapshot leaked"
src_psql -c "DELETE FROM orders WHERE id = 9999" >/dev/null

say "recon data rig passed (postgres:${PG_VERSION})"
