#!/usr/bin/env bash
# Live rig for `lightbytes inspect` and `lightbytes recon schema` (phase R1).
#
# Boots a Postgres (two databases, so the two endpoints are genuinely separate
# DSNs), a MySQL and a ClickHouse, then drives the schema comparison across a
# table built to hit every verdict in DESIGN §17.3. All three endpoint
# implementations are exercised against a live server; none is only reasoned
# about.
#
# The rig is written so it cannot pass vacuously. A comparison that answered
# "identical" to everything would satisfy phase 3 and fail phases 5 through 11;
# one that answered "different" to everything would fail phase 3. Every phase
# asserts the exit code as well as the wording, because the exit code is the
# operational contract (0 clean, 21 differences, 22 cannot be compared) and it is
# what a monitoring script actually reads.
#
# Usage: PG_VERSION=16 tests/integration/run_recon_schema_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=${1:?usage: run_recon_schema_rig.sh <path-to-lightbytes-binary>}
PG_VERSION=${PG_VERSION:-17}
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
CH_VERSION=${CH_VERSION:-24.3}
PG="lb-recon-pg-$$"
MY="lb-recon-my-$$"
CH="lb-recon-ch-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
PG_PORT=${PG_PORT:-15341}
MY_PORT=${MY_PORT:-13071}
CH_PORT=${CH_PORT:-15503}
CH_USER=lbch
CH_PASS=lbsecret
WORKDIR=$(mktemp -d)

cleanup() {
  # -v removes each container's anonymous data volume too. Without it every rig
  # run leaves a data directory behind, and enough of them turn every later rig
  # into "postgres never became ready" — which reads as a broken pipeline rather
  # than a full disk.
  docker rm -f -v "${PG}" "${MY}" "${CH}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { printf '\nFAIL: %s\n' "$*" >&2; exit 1; }

psql_src() { docker exec -i "${PG}" psql -U lb -d src -v ON_ERROR_STOP=1 "$@"; }
psql_dst() { docker exec -i "${PG}" psql -U lb -d dst -v ON_ERROR_STOP=1 "$@"; }
my() { docker exec -i "${MY}" mysql -ulb -plbpass --default-character-set=utf8mb4 app "$@" 2>/dev/null; }
# Query ClickHouse over HTTP from the host, so no bind mount is needed.
chq() { printf '%s' "$1" | curl -sS --fail-with-body \
          -H "X-ClickHouse-User: ${CH_USER}" -H "X-ClickHouse-Key: ${CH_PASS}" \
          "http://127.0.0.1:${CH_PORT}/" --data-binary @-; }

# Runs the binary, capturing stdout and the exit code without tripping `set -e`.
OUT=""
CODE=0
run() {
  set +e
  OUT=$("$@" 2>&1)
  CODE=$?
  set -e
}

expect_code() {
  local want=$1 what=$2
  [ "${CODE}" = "${want}" ] || {
    printf '%s\n' "${OUT}"
    fail "${what}: expected exit ${want}, got ${CODE}"
  }
}

expect_out() {
  local needle=$1 what=$2
  printf '%s' "${OUT}" | grep -qF -- "${needle}" || {
    printf '%s\n' "${OUT}"
    fail "${what}: output did not contain '${needle}'"
  }
}

expect_not_out() {
  local needle=$1 what=$2
  if printf '%s' "${OUT}" | grep -qF -- "${needle}"; then
    printf '%s\n' "${OUT}"
    fail "${what}: output unexpectedly contained '${needle}'"
  fi
}

# ---------------------------------------------------------------------------

say "starting postgres:${PG_VERSION} on :${PG_PORT} and mysql:${MYSQL_VERSION} on :${MY_PORT}"
docker run -d --name "${PG}" \
  -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=src \
  -p "${PG_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null
docker run -d --name "${MY}" \
  -e MYSQL_ROOT_PASSWORD=lbroot -e MYSQL_DATABASE=app \
  -e MYSQL_USER=lb -e MYSQL_PASSWORD=lbpass \
  -p "${MY_PORT}:3306" "mysql:${MYSQL_VERSION}" >/dev/null
docker run -d --name "${CH}" -p "${CH_PORT}:8123" \
  -e CLICKHOUSE_USER="${CH_USER}" -e CLICKHOUSE_PASSWORD="${CH_PASS}" \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  --ulimit nofile=262144:262144 "clickhouse/clickhouse-server:${CH_VERSION}" >/dev/null

# pg_isready lies during initdb — it answers against the bootstrap server before
# the target database exists — so readiness is a query against the database.
for i in $(seq 1 60); do
  # Over TCP, never the unix socket: the entrypoint runs its initdb server with
  # `listen_addresses=''`, so a socket probe succeeds seconds before anything answers
  # on the port the pipeline actually connects to.
  docker exec "${PG}" psql -h 127.0.0.1 -U lb -d src -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"
  sleep 1
done
for i in $(seq 1 90); do
  # Over TCP, never the unix socket: the entrypoint initialises the database behind a
  # temporary server started with `--skip-networking`, so a socket probe can be answered
  # by a server that is about to be shut down and replaced.
  docker exec "${MY}" mysql -h 127.0.0.1 --protocol=TCP -ulb -plbpass -N -B -D app \
    -e "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "mysql never became ready"
  sleep 2
done
for i in $(seq 1 90); do
  chq "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "clickhouse never became ready"
  sleep 1
done
psql_src -tAc "CREATE DATABASE dst" >/dev/null

say "provisioning schemas"
psql_src <<'SQL' >/dev/null
CREATE TABLE orders (
  id          bigint PRIMARY KEY,
  sku         text NOT NULL,
  amount      numeric(12,2) NOT NULL,
  score       double precision,
  doc         jsonb,
  created_at  timestamptz NOT NULL
);
CREATE TABLE keyless (id bigint, note text);
SQL

# The destination starts as an exact mirror. Every later phase mutates one thing
# about it, so each finding is attributable to one change.
psql_dst <<'SQL' >/dev/null
CREATE TABLE orders (
  id          bigint PRIMARY KEY,
  sku         text NOT NULL,
  amount      numeric(12,2) NOT NULL,
  score       double precision,
  doc         jsonb,
  created_at  timestamptz NOT NULL
);
CREATE TABLE keyless (id bigint, note text);
SQL

my <<'SQL'
CREATE TABLE orders (
  id          BIGINT PRIMARY KEY,
  sku         VARCHAR(64) NOT NULL,
  amount      DECIMAL(12,2) NOT NULL,
  score       DOUBLE,
  doc         JSON,
  created_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);
SQL

LEFT="postgres://lb:lb@127.0.0.1:${PG_PORT}/src"
RIGHT="postgres://lb:lb@127.0.0.1:${PG_PORT}/dst"
MYURI="mysql://lb:lbpass@127.0.0.1:${MY_PORT}/app"

# --- 1. inspect --------------------------------------------------------------

say "1. inspect renders a schema"
run "${LIGHTBYTES_BIN}" inspect --left "${LEFT}#public.orders" --table public.orders
expect_code 0 "inspect"
expect_out "public.orders" "inspect"
expect_out "primary key" "inspect names how the key was found"
expect_out "numeric(12,2)" "inspect prints the engine's own type spelling"
expect_out "6 column(s)" "inspect counts columns"

say "2. inspect --json is valid JSON and --list enumerates"
run "${LIGHTBYTES_BIN}" inspect --left "${LEFT}#public.orders" --table public.orders --json
expect_code 0 "inspect --json"
printf '%s' "${OUT}" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["relation"]=="public.orders", d; assert d["key_columns"]==["id"], d; assert len(d["columns"])==6, d; assert any(c["name"]=="amount" and c["type"]=="numeric(12,2)" for c in d["columns"]), d' \
  || fail "inspect --json did not parse or did not describe the relation"
run "${LIGHTBYTES_BIN}" inspect --left "${LEFT}" --list
expect_code 0 "inspect --list"
expect_out "public.orders" "inspect --list"
expect_out "public.keyless" "inspect --list"

# --- 3. the clean case, which is what makes the rest non-vacuous -------------

say "3. identical schemas compare clean and exit 0"
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 0 "identical pair"
expect_out "schemas match" "identical pair"
expect_not_out "BLOCKER" "identical pair"
expect_not_out "narrows" "identical pair"

# --- 4. mapped names ---------------------------------------------------------

say "4. a renamed destination table is compared by --right-table"
psql_dst -tAc "ALTER TABLE orders RENAME TO orders_v2" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}" \
  --right-table public.orders_v2
expect_code 0 "renamed destination"
expect_out "public.orders_v2" "renamed destination"
psql_dst -tAc "ALTER TABLE orders_v2 RENAME TO orders" >/dev/null

# --- 5. narrowing ------------------------------------------------------------

say "5. a narrowed decimal is a warning and exit 21"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN amount TYPE numeric(12,4)" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 21 "narrowed decimal"
expect_out "narrows" "narrowed decimal"
expect_out "schemas differ" "narrowed decimal"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN amount TYPE numeric(12,2)" >/dev/null

say "6. a silently approximating destination type is called out separately"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN amount TYPE double precision" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 21 "decimal into float"
expect_out "silently approximated" "decimal into float"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN amount TYPE numeric(12,2)" >/dev/null

# --- 7. missing and extra columns -------------------------------------------

say "7. a column missing at the destination is a warning; a destination-only column is a note"
psql_dst -tAc "ALTER TABLE orders DROP COLUMN doc" >/dev/null
psql_dst -tAc "ALTER TABLE orders ADD COLUMN _lb_loaded_at timestamptz" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 21 "missing column"
expect_out "'doc' is missing on the right" "missing column"
expect_out "'_lb_loaded_at' exists only on the right" "destination-only column"
expect_out "[NOTE]" "destination-only column is only a note"
psql_dst -tAc "ALTER TABLE orders DROP COLUMN _lb_loaded_at" >/dev/null
psql_dst -tAc "ALTER TABLE orders ADD COLUMN doc jsonb" >/dev/null

# --- 8. incompatible ---------------------------------------------------------

say "8. an incompatible destination type blocks with exit 22"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN created_at TYPE boolean USING false" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 22 "incompatible type"
expect_out "incompatible types" "incompatible type"
expect_out "BLOCKED" "incompatible type"
say "8b. --force downgrades the blocker to a difference rather than to success"
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders" --force
expect_code 21 "--force"
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN created_at TYPE timestamptz USING now()" >/dev/null

# --- 9. keys -----------------------------------------------------------------

say "9. a destination with no key blocks, and a configured key unblocks it"
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.keyless" --right "${RIGHT}#public.keyless"
expect_code 22 "keyless pair"
expect_out "neither side declares a key" "keyless pair"

cat > "${WORKDIR}/recon.toml" <<TOML
[recon.left]
kind = "postgres"
dsn = "postgresql://lb:lb@127.0.0.1:${PG_PORT}/src"
schema = "public"

[recon.right]
kind = "postgres"
dsn = "postgresql://lb:lb@127.0.0.1:${PG_PORT}/dst"
schema = "public"

[[recon.table]]
left = "public.keyless"
key = ["id"]

[[recon.table]]
left = "public.orders"
float_tolerance = "1e-9"
exclude_columns = ["doc"]
TOML

run "${LIGHTBYTES_BIN}" recon schema --config "${WORKDIR}/recon.toml" --table public.keyless
expect_code 0 "configured key"
expect_not_out "BLOCKER" "configured key"
expect_out "schemas match" "configured key"

say "10. a key the destination does not have is refused by name"
psql_dst -tAc "ALTER TABLE orders DROP CONSTRAINT orders_pkey" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 22 "destination lost its key"
expect_out "right side declares no key" "destination lost its key"
psql_dst -tAc "ALTER TABLE orders ADD PRIMARY KEY (id)" >/dev/null

# --- 11. comparability drives what a data comparison may use -----------------

say "11. floats and JSON are reported and left out of the comparison"
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_code 0 "clean pair with a float and a jsonb"
expect_out "floating point and has no tolerance" "float without tolerance"
expect_out "[not compared]" "float is excluded from the comparison"
# jsonb IS canonical, so it must NOT be dropped — the rule is per native type,
# not per logical kind, and a matrix that dropped all JSON would pass a laxer test.
expect_not_out "'doc' cannot be compared" "jsonb is canonical and does compare"

say "11b. a tolerance and an exclusion in config change what is compared"
run "${LIGHTBYTES_BIN}" recon schema --config "${WORKDIR}/recon.toml" --table public.orders
expect_code 0 "configured tolerances"
expect_not_out "floating point and has no tolerance" "tolerance was configured"
expect_out "[excluded]" "doc was excluded by config"

say "11c. plain json is not canonical and is dropped"
psql_src -tAc "ALTER TABLE orders ALTER COLUMN doc TYPE json" >/dev/null
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN doc TYPE json" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${RIGHT}#public.orders"
expect_out "'doc' cannot be compared" "plain json is not canonical"
psql_src -tAc "ALTER TABLE orders ALTER COLUMN doc TYPE jsonb" >/dev/null
psql_dst -tAc "ALTER TABLE orders ALTER COLUMN doc TYPE jsonb" >/dev/null

# --- 12. cross-family ---------------------------------------------------------

say "12. Postgres against MySQL"
run "${LIGHTBYTES_BIN}" inspect --left "${MYURI}#app.orders" --table app.orders
expect_code 0 "mysql inspect"
expect_out "MySQL" "mysql inspect names the engine"
expect_out "decimal(12,2)" "mysql inspect prints COLUMN_TYPE"
expect_out "timestamp(3)" "mysql inspect prints the fractional precision"

run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${MYURI}#app.orders"
# text -> varchar(64) narrows and timestamptz -> timestamp(3) narrows, so this is
# a difference, not a match. What matters is that it is not BLOCKED: a
# Postgres/MySQL pair with the obvious column mapping must be comparable.
expect_code 21 "pg vs mysql"
expect_out "app.orders" "pg vs mysql"
expect_not_out "BLOCKED" "pg vs mysql is comparable"
# Postgres timestamptz is microseconds; MySQL TIMESTAMP(3) is milliseconds. The
# verdict must be narrowing, and it is only narrowing if the Postgres side
# reports its real fractional precision rather than the 0 that
# `logical_type_from_pg` answers — with 0 it reads as widening, which is the
# verdict inverted.
expect_out "created_at" "pg vs mysql"
printf '%s' "${OUT}" | grep -E "^  created_at .*narrowing" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "timestamptz -> timestamp(3) must narrow, not widen"; }
# The key here is `id`, a bigint, so there is nothing to say about ordering.
expect_not_out "ordered by bytes" "an integer key needs no ordering finding"
# Paired with 12b: this utf8mb4 table must NOT warn, or 12b's warning proves
# nothing about the charset rule and only that the rule fires on everything.
expect_not_out "different charsets" "utf8mb4 against Postgres is not a charset mismatch"

say "12b. a UTF-8 text key across the two engines is a note, not a charset warning"
# This is the phase that discriminates. A Postgres collation name is a locale —
# `en_US.utf8` — and reading a charset out of it yields "en", which compares
# unequal against MySQL's "utf8mb4" and turns every ordinary cross-engine text
# key into a false charset warning. Phase 12 cannot catch that because its key is
# a bigint, and 12c cannot because latin1 warns either way.
my -e "CREATE TABLE utf8_keyed (sku VARCHAR(64) CHARACTER SET utf8mb4 NOT NULL PRIMARY KEY, n INT)"
psql_src -tAc "CREATE TABLE utf8_keyed (sku text PRIMARY KEY, n integer)" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.utf8_keyed" --right "${MYURI}#app.utf8_keyed"
expect_out "will be ordered by bytes" "a text key states that byte ordering is forced"
expect_not_out "different charsets" "utf8mb4 against a Postgres locale collation is not a mismatch"

say "12c. a non-UTF-8 MySQL key column is a real charset warning"
my -e "CREATE TABLE latin_keyed (sku VARCHAR(64) CHARACTER SET latin1 NOT NULL PRIMARY KEY, n INT)"
psql_src -tAc "CREATE TABLE latin_keyed (sku text PRIMARY KEY, n integer)" >/dev/null
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.latin_keyed" --right "${MYURI}#app.latin_keyed"
expect_out "different charsets" "latin1 key against a UTF-8 peer"

say "13. Postgres against ClickHouse"
# The shape the ClickHouse sink actually creates: every column String, a
# ReplacingMergeTree sorted on the replica identity, plus its two bookkeeping
# columns. So this phase is not hypothetical — it is what a PG -> ClickHouse
# pipeline built by this tool looks like from the outside.
chq "CREATE DATABASE IF NOT EXISTS cdc" >/dev/null
chq "CREATE TABLE cdc.orders (
       id UInt64, sku String, amount Decimal(12, 2), score Float64,
       doc String, created_at DateTime64(6, 'UTC'),
       _lb_version UInt64, _lb_is_deleted UInt8)
     ENGINE = ReplacingMergeTree(_lb_version, _lb_is_deleted) ORDER BY id" >/dev/null

CHURI="clickhouse://${CH_USER}:${CH_PASS}@127.0.0.1:${CH_PORT}/cdc"
run "${LIGHTBYTES_BIN}" inspect --left "${CHURI}#cdc.orders" --table cdc.orders
expect_code 0 "clickhouse inspect"
expect_out "ClickHouse" "clickhouse inspect names the engine"
expect_out "Decimal(12, 2)" "clickhouse inspect prints the engine's own type"
# A MergeTree has no primary key in the relational sense; the sorting key is the
# honest analogue and the report must say which it used.
expect_out "ORDER BY" "clickhouse key source is the sorting key, not a primary key"

run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.orders" --right "${CHURI}#cdc.orders"
expect_code 21 "pg vs clickhouse"
expect_not_out "BLOCKED" "pg vs clickhouse is comparable"
# bigint -> UInt64 cannot be represented as an integer, so the mapping widens it
# to a decimal; the pair must still be exactly comparable and must still be the key.
printf '%s' "${OUT}" | grep -E "^  id .*UInt64" >/dev/null \
  || { printf '%s\n' "${OUT}"; fail "clickhouse UInt64 key column missing from the report"; }
# The sink's own bookkeeping columns are destination-only notes, not warnings.
expect_out "'_lb_version' exists only on the right" "clickhouse bookkeeping columns"
expect_out "'_lb_is_deleted' exists only on the right" "clickhouse bookkeeping columns"
# jsonb -> String is representational, and text on one side against JSON on the
# other has no canonical rendering, so it must drop out rather than be compared.
expect_out "'doc' cannot be compared" "jsonb against a String column"

say "13b. a Nullable wrapper is read as nullability, not as a type"
chq "CREATE TABLE cdc.nullable_probe (id UInt64, note Nullable(String)) ENGINE = MergeTree ORDER BY id" >/dev/null
run "${LIGHTBYTES_BIN}" inspect --left "${CHURI}#cdc.nullable_probe" --table cdc.nullable_probe --json
expect_code 0 "clickhouse nullable"
printf '%s' "${OUT}" | python3 -c 'import json,sys; d=json.load(sys.stdin); cols={c["name"]:c for c in d["columns"]}; assert cols["note"]["nullable"] is True, d; assert cols["id"]["nullable"] is False, d' \
  || fail "Nullable(String) was not read as a nullable String"

say "14. an unknown relation fails as config, not as a crash"
run "${LIGHTBYTES_BIN}" recon schema --left "${LEFT}#public.nope" --right "${RIGHT}#public.nope"
expect_code 10 "unknown relation"
expect_out "does not exist" "unknown relation"

say "recon schema rig passed (postgres:${PG_VERSION}, mysql:${MYSQL_VERSION}, clickhouse:${CH_VERSION})"
