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
SRC_PORT=${SRC_PORT:-54361}
DST_PORT=${DST_PORT:-54362}
WORKDIR=$(mktemp -d)

cleanup() {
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

for i in $(seq 1 60); do src_psql -c "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "source postgres never became ready"; sleep 1; done
for i in $(seq 1 60); do dst_psql -c "SELECT 1" >/dev/null 2>&1 && break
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

say "recon data rig passed (postgres:${PG_VERSION})"
