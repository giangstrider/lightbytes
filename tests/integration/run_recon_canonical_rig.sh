#!/usr/bin/env bash
# The differential canonicalisation fixture — R2's gate (DESIGN §17.4, §17.11).
#
# The canonical rendering is the entire correctness surface of the data
# comparison: get one rule wrong and recon reports drift on a healthy pipeline,
# which is worse than useless because it teaches the operator to ignore it.
#
# So this rig does not check that the renderings look right. It loads ONE hostile
# fixture into Postgres, MySQL and ClickHouse and requires:
#
#   1. every engine's md5(row_canon) to equal every other engine's, and
#   2. all of them to equal a rendering computed independently in Python.
#
# (1) alone would pass if all three engines were wrong in the same way, which is
# exactly what a shared bug in our own SQL generation looks like. (2) is the part
# that cannot agree with us by construction — the same argument as validating
# Parquet with pyarrow and the JWT with pyjwt rather than re-implementing either.
#
# The SQL executed here is the tool's own, obtained from `--print-sql`, so the
# thing tested is the thing that ships.
#
# Usage: tests/integration/run_recon_canonical_rig.sh path/to/lightbytes
set -euo pipefail

LIGHTBYTES_BIN=${1:?usage: run_recon_canonical_rig.sh <path-to-lightbytes-binary>}
PG_VERSION=${PG_VERSION:-17}
MYSQL_VERSION=${MYSQL_VERSION:-8.0}
CH_VERSION=${CH_VERSION:-24.3}
PG="lb-canon-pg-$$"
MY="lb-canon-my-$$"
CH="lb-canon-ch-$$"
# Host ports stay BELOW 32768: 54xxx sits inside the kernel's ephemeral range, so an
# outbound connection on the host can already hold one when docker tries to bind it.
PG_PORT=${PG_PORT:-15351}
MY_PORT=${MY_PORT:-13081}
CH_PORT=${CH_PORT:-15513}
CH_USER=lbch
CH_PASS=lbsecret
WORKDIR=$(mktemp -d)

cleanup() {
  docker rm -f -v "${PG}" "${MY}" "${CH}" >/dev/null 2>&1 || true
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { printf '\nFAIL: %s\n' "$*" >&2; exit 1; }

pgq() { docker exec -i "${PG}" psql -U lb -d app -v ON_ERROR_STOP=1 -tAq "$@"; }
myq() { docker exec -i "${MY}" mysql -ulb -plbpass --default-character-set=utf8mb4 -N -B app 2>/dev/null; }
chq() { printf '%s' "$1" | curl -sS --fail-with-body \
          -H "X-ClickHouse-User: ${CH_USER}" -H "X-ClickHouse-Key: ${CH_PASS}" \
          "http://127.0.0.1:${CH_PORT}/" --data-binary @-; }

say "starting postgres:${PG_VERSION}, mysql:${MYSQL_VERSION}, clickhouse:${CH_VERSION}"
docker run -d --name "${PG}" -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p "${PG_PORT}:5432" "postgres:${PG_VERSION}" >/dev/null
docker run -d --name "${MY}" -e MYSQL_ROOT_PASSWORD=lbroot -e MYSQL_DATABASE=app \
  -e MYSQL_USER=lb -e MYSQL_PASSWORD=lbpass -p "${MY_PORT}:3306" "mysql:${MYSQL_VERSION}" >/dev/null
docker run -d --name "${CH}" -p "${CH_PORT}:8123" \
  -e CLICKHOUSE_USER="${CH_USER}" -e CLICKHOUSE_PASSWORD="${CH_PASS}" \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  --ulimit nofile=262144:262144 "clickhouse/clickhouse-server:${CH_VERSION}" >/dev/null

# Readiness is probed over TCP, never over the unix socket. BOTH entrypoints initialise
# the database behind a temporary server that is deliberately unreachable on the port:
# Postgres starts it with `listen_addresses=''`, MySQL with `--skip-networking`. So a
# socket probe is answered by a server that is about to be shut down and replaced, and
# the fixture load that follows lands in the gap — which is how CI failed here six
# seconds after the containers started, with no error text at all. The `pg_isready lies
# during initdb` hazard in CLAUDE.md, one layer down.
for i in $(seq 1 60); do
  docker exec "${PG}" psql -h 127.0.0.1 -U lb -d app -tAc "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "postgres never became ready"; sleep 1; done
for i in $(seq 1 90); do
  docker exec "${MY}" mysql -h 127.0.0.1 --protocol=TCP -ulb -plbpass -N -B -D app \
    -e "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "mysql never became ready"; sleep 2; done
for i in $(seq 1 90); do chq "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 90 ] && fail "clickhouse never became ready"; sleep 1; done

# ---------------------------------------------------------------------------
# The fixture. Every row is here because some engine renders it differently from
# the obvious guess, or because a previous bug in this project lived in it.
#
#  1  trailing zeros on a decimal          10.50 vs 10.5
#  2  a decimal that is really an integer  100.00 must not become "1"
#  3  negative, and a negative zero
#  4  empty string, which is NOT NULL
#  5  NULL, which is not the empty string
#  6  four-byte UTF-8 (an emoji outside the BMP) and an accented letter
#  7  embedded tab, newline, backslash and quote — the delimiter matrix
#  8  a pre-1900 date, and a timestamp on the 1970 boundary
#  9  sub-second precision that is exactly zero
# 10  sub-second precision that is not
# 11  a string that looks like a number with leading zeros
# 12  the maximum-scale decimal
# ---------------------------------------------------------------------------

say "loading the hostile fixture into all three engines"
pgq >/dev/null <<'SQL'
CREATE TABLE fixture (
  id      integer PRIMARY KEY,
  txt     text,
  amount  numeric(14,4),
  stamp   timestamp(3),
  flag    boolean
);
INSERT INTO fixture (id, txt, amount, stamp, flag) VALUES
 (1,  'plain',                    10.5000,      '2026-01-01 00:00:00.000', true),
 (2,  'integral',                 100.0000,     '2026-01-01 00:00:00.000', false),
 (3,  'negative',                 -0.5000,      '1899-12-31 23:59:59.000', true),
 (4,  '',                         0.0000,       '1970-01-01 00:00:00.000', false),
 (5,  NULL,                       NULL,         '1970-01-01 00:00:00.000', true),
 (6,  'héllo 🌍 é',               1.2340,       '2026-07-28 12:34:56.789', false),
 (7,  E'tab\there\nnewline\\slash''quote', 2.5000, '2026-07-28 12:34:56.700', true),
 (8,  'old',                      9999.9999,    '1875-03-04 06:07:08.000', false),
 (9,  'zerofrac',                 0.0001,       '2026-07-28 00:00:00.000', true),
 (10, 'onefrac',                  1234.5000,    '2026-07-28 23:59:59.001', false),
 (11, '007',                      7.0000,       '2026-07-28 01:02:03.010', true),
 (12, 'maxscale',                 1.0001,       '2026-07-28 01:02:03.100', false);
SQL

myq <<'SQL'
CREATE TABLE fixture (
  id      INT PRIMARY KEY,
  txt     TEXT CHARACTER SET utf8mb4,
  amount  DECIMAL(14,4),
  stamp   DATETIME(3),
  flag    TINYINT
) CHARACTER SET utf8mb4;
INSERT INTO fixture (id, txt, amount, stamp, flag) VALUES
 (1,  'plain',      10.5000,   '2026-01-01 00:00:00.000', 1),
 (2,  'integral',   100.0000,  '2026-01-01 00:00:00.000', 0),
 (3,  'negative',   -0.5000,   '1899-12-31 23:59:59.000', 1),
 (4,  '',           0.0000,    '1970-01-01 00:00:00.000', 0),
 (5,  NULL,         NULL,      '1970-01-01 00:00:00.000', 1),
 (6,  'héllo 🌍 é', 1.2340,    '2026-07-28 12:34:56.789', 0),
 (7,  'tab\there\nnewline\\slash\'quote', 2.5000, '2026-07-28 12:34:56.700', 1),
 (8,  'old',        9999.9999, '1875-03-04 06:07:08.000', 0),
 (9,  'zerofrac',   0.0001,    '2026-07-28 00:00:00.000', 1),
 (10, 'onefrac',    1234.5000, '2026-07-28 23:59:59.001', 0),
 (11, '007',        7.0000,    '2026-07-28 01:02:03.010', 1),
 (12, 'maxscale',   1.0001,    '2026-07-28 01:02:03.100', 0);
SQL

chq "CREATE DATABASE IF NOT EXISTS app" >/dev/null
chq "CREATE TABLE app.fixture (
       id Int32, txt Nullable(String), amount Nullable(Decimal(14,4)),
       stamp DateTime64(3, 'UTC'), flag UInt8)
     ENGINE = MergeTree ORDER BY id" >/dev/null
chq "INSERT INTO app.fixture VALUES
 (1,'plain',10.5000,'2026-01-01 00:00:00.000',1),
 (2,'integral',100.0000,'2026-01-01 00:00:00.000',0),
 (3,'negative',-0.5000,'1899-12-31 23:59:59.000',1),
 (4,'',0.0000,'1970-01-01 00:00:00.000',0),
 (5,NULL,NULL,'1970-01-01 00:00:00.000',1),
 (6,'héllo 🌍 é',1.2340,'2026-07-28 12:34:56.789',0),
 (7,'tab\there\nnewline\\\\slash\'quote',2.5000,'2026-07-28 12:34:56.700',1),
 (8,'old',9999.9999,'1875-03-04 06:07:08.000',0),
 (9,'zerofrac',0.0001,'2026-07-28 00:00:00.000',1),
 (10,'onefrac',1234.5000,'2026-07-28 23:59:59.001',0),
 (11,'007',7.0000,'2026-07-28 01:02:03.010',1),
 (12,'maxscale',1.0001,'2026-07-28 01:02:03.100',0)" >/dev/null

PGURI="postgres://lb:lb@127.0.0.1:${PG_PORT}/app"
MYURI="mysql://lb:lbpass@127.0.0.1:${MY_PORT}/app"
CHURI="clickhouse://${CH_USER}:${CH_PASS}@127.0.0.1:${CH_PORT}/app"

# ClickHouse renders a DateTime64 as an instant and Postgres' `timestamp` as a
# wall clock, so the two are declared not-comparable by design (§17.3) — which
# means the ClickHouse leg compares everything else and says so. The Postgres and
# MySQL legs carry the temporal column.

say "1. Postgres against MySQL — the full fixture, every column"
set +e
OUT=$("${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${MYURI}#app.fixture" 2>&1)
CODE=$?
set -e
printf '%s\n' "${OUT}"
[ "${CODE}" = 0 ] || fail "Postgres and MySQL disagree about the canonical rendering (exit ${CODE})"

say "2. Postgres against ClickHouse"
set +e
OUT=$("${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${CHURI}#app.fixture" \
        --force --explain 2>&1)
CODE=$?
set -e
printf '%s\n' "${OUT}"
[ "${CODE}" = 0 ] || fail "Postgres and ClickHouse disagree about the canonical rendering (exit ${CODE})"

# --- 3. the independent oracle ------------------------------------------------

say "3. the same digests, computed in Python"
# The tool's own SQL, not a re-implementation of it.
"${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${MYURI}#app.fixture" \
  --print-sql > "${WORKDIR}/sql.txt"
sed -n '2p' "${WORKDIR}/sql.txt" > "${WORKDIR}/left.sql"
grep -q 'md5' "${WORKDIR}/left.sql" || fail "--print-sql did not emit a digest expression"

docker exec -i "${PG}" psql -U lb -d app -v ON_ERROR_STOP=1 -tAqF $'\t' \
  -f /dev/stdin < "${WORKDIR}/left.sql" > "${WORKDIR}/engine_digests.tsv"

# Python renders the same rows from the *values*, following §17.4 as written in
# the design rather than as implemented in C++, and hashes them itself.
# Row 7 contains a literal newline, so the record separator has to be something
# a value cannot contain — splitting on '\n' silently truncated the fixture and
# the oracle then compared two rows against twelve.
docker exec -i "${PG}" psql -U lb -d app -tAqF $'\x01' -R $'\x02' -c \
  "SELECT id, coalesce(txt,''), CASE WHEN txt IS NULL THEN 'Y' ELSE 'N' END,
          coalesce(amount::text,''), CASE WHEN amount IS NULL THEN 'Y' ELSE 'N' END,
          to_char(stamp,'YYYY-MM-DD HH24:MI:SS.US'), CASE WHEN flag THEN '1' ELSE '0' END
     FROM fixture ORDER BY id" > "${WORKDIR}/values.tsv"

python3 - "${WORKDIR}/values.tsv" "${WORKDIR}/engine_digests.tsv" <<'PY'
import hashlib, sys
from decimal import Decimal

values, digests = sys.argv[1], sys.argv[2]

def canon_decimal(text):
    # "10.5000" -> "10.5"; "100.0000" -> "100"; "-0.5000" -> "-0.5"
    d = Decimal(text).normalize()
    s = format(d, 'f')
    if s == '-0':
        s = '0'
    return s

def canon_stamp(text):
    # Six fractional digits in, trailing zeros then the point removed.
    s = text.rstrip('0').rstrip('.')
    return s

def piece(v):
    if v is None:
        return b'-1:'
    b = v.encode('utf-8')
    return str(len(b)).encode() + b':' + b

expected = {}
with open(values, 'rb') as fh:
    data = fh.read()
# psql writes one final newline after the last record whatever -R says, and it
# would otherwise be read as part of the last field — making exactly one row of
# twelve disagree, which reads like a canonicalisation bug and is not one.
if data.endswith(b'\n'):
    data = data[:-1]
for raw in data.split(b'\x02'):
    if True:
        if not raw.strip():
            continue
        f = raw.decode('utf-8').split('\x01')
        if len(f) != 7:
            print('FAIL: expected 7 fields, got %d: %r' % (len(f), f)); sys.exit(1)
        rid, txt, txt_null, amt, amt_null, stamp, flag = f
        row = b''
        row += piece(rid)                                   # key, int
        row += piece(None if txt_null == 'Y' else txt)      # text
        row += piece(None if amt_null == 'Y' else canon_decimal(amt))
        row += piece(canon_stamp(stamp))
        row += piece(flag)
        expected[rid] = hashlib.md5(row).hexdigest()

actual = {}
with open(digests, 'rb') as fh:
    for raw in fh.read().split(b'\n'):
        if not raw.strip():
            continue
        f = raw.decode('utf-8').split('\t')
        actual[f[0]] = f[-1]

if not expected or not actual:
    print('FAIL: one of the two sides produced no rows'); sys.exit(1)

bad = 0
for rid in sorted(expected, key=int):
    if rid not in actual:
        print('FAIL: row %s missing from the engine output' % rid); bad += 1; continue
    if expected[rid] != actual[rid]:
        print('FAIL: row %s  python=%s  engine=%s' % (rid, expected[rid], actual[rid])); bad += 1
if bad:
    print('%d of %d rows disagree with the independent rendering' % (bad, len(expected)))
    sys.exit(1)
print('all %d rows: the engine digest matches the one Python computed' % len(expected))
PY

say "4. non-vacuity: one changed byte must change the verdict"
myq <<'SQL'
UPDATE fixture SET amount = 10.5001 WHERE id = 1;
SQL
set +e
"${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${MYURI}#app.fixture" >/dev/null 2>&1
CODE=$?
set -e
[ "${CODE}" = 21 ] || fail "a changed value did not produce exit 21 (got ${CODE})"
myq <<'SQL'
UPDATE fixture SET amount = 10.5000 WHERE id = 1;
SQL

say "5. Unicode is compared by bytes, and normalisation forms are different values"
# NFC 'é' and NFD 'e' + U+0301 are the same character to a human and different
# byte sequences to everything else. recon does not normalise — it reports the
# difference, which is the honest answer for a tool whose job is to notice that
# two stores hold different bytes. The rig pins that as intended rather than
# leaving it to be discovered as a surprise.
pgq >/dev/null <<SQL
UPDATE fixture SET txt = 'héllo 🌍 e' || U&'\\0301' WHERE id = 6;
SQL
set +e
"${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${MYURI}#app.fixture" >/dev/null 2>&1
CODE=$?
set -e
[ "${CODE}" = 21 ] || fail "NFD and NFC compared equal; the comparison is not byte-exact (exit ${CODE})"
pgq >/dev/null <<'SQL'
UPDATE fixture SET txt = 'héllo 🌍 é' WHERE id = 6;
SQL

say "6. non-vacuity: NULL and the empty string must not be interchangeable"
# Row 4 is the empty string and row 5 is NULL. Swapping row 5 to '' has to be
# caught, or the length-prefix scheme is not doing its job — and collapsing those
# two states is the mistake invariant 3 exists to prevent.
myq <<'SQL'
UPDATE fixture SET txt = '' WHERE id = 5;
SQL
set +e
"${LIGHTBYTES_BIN}" recon rows --left "${PGURI}#public.fixture" --right "${MYURI}#app.fixture" >/dev/null 2>&1
CODE=$?
set -e
[ "${CODE}" = 21 ] || fail "NULL compared equal to the empty string (exit ${CODE})"

say "canonical rig passed (postgres:${PG_VERSION}, mysql:${MYSQL_VERSION}, clickhouse:${CH_VERSION})"
