# CLAUDE.md — working context for LightBytes

Read this first. It captures the decisions, invariants and habits that are not
obvious from the code, so a fresh session (or a new machine) can pick up
without re-deriving them.

## What this is

A single static C++23 binary that replicates Postgres via logical decoding.
**North star: be to data movement what DuckDB is to analytics** — one process,
one machine, larger-than-memory by design, no cluster, no broker, no JVM,
no orchestrator. Distributed operation is a non-goal *by conviction*, not a
limitation to fix later.

**A second axis, decided 2026-07-28: data reconciliation.** Not a feature of the
pipeline but a peer capability — compare two things, where either may be a
database, a file or an object store: schemas (with an interchange-compatibility
verdict across families), keys, whole-row hashes, and aggregate metrics. Design
in [DESIGN.md §17](DESIGN.md), sequenced as R1–R5 in §14. **R1 and R2 are
shipped and rig-verified**: `inspect`, `recon schema`, `recon keys`, `recon rows`
across Postgres, MySQL and ClickHouse, all three executed against live servers.
The canonical rendering of §17.4 is cross-checked against Python, not only
against the engines — and it cost three bugs to get right, so treat the
still-unexecuted parts (metrics, file endpoints) the same way. Recon's false
positives are worse than its false negatives: a phantom difference teaches the
operator to ignore the tool, after which it is worse than absent. DESIGN §15
risk 7.

Full architecture: [DESIGN.md](DESIGN.md). Research behind it:
[docs/research/](docs/research/). Design Q&A log: [docs/qa/](docs/qa/).

## Current state

Postgres → Postgres works and is rig-verified on PG 13–17. **MySQL → Postgres** works
and is rig-verified on MySQL 8.0, every verb. The **S3** and **ClickHouse**
sinks are rig-verified, for a Postgres source only — they refuse another source by name,
because their keys, version column and progress record are all Postgres-LSN-shaped.
**Snowflake, BigQuery and Databricks are EXPERIMENTAL** — built, unit-tested and reachable
from `run` (which prints a warning), but no HTTP path has ever been executed against a live
account. Each header carries a banner listing exactly what is tested and what is not; keep
those honest. Exactly one `[sink.*]` may be configured — `make_sink` applies the first, so a
second would be silently ignored.

```
lightbytes check         12 preflights against source and sink
lightbytes setup-source  create/reconcile publication (+ PG15 column lists)
lightbytes snapshot      parallel CTID load (--resume, --workers, --rows-per-partition)
lightbytes run           stream CDC; /metrics + /healthz on 127.0.0.1:7644
lightbytes resync        rebuild one table into a shadow and swap it in, pipeline live
lightbytes status        slot health, watermark, lag
lightbytes doctor        findings with remediation; exit code by severity
lightbytes inspect       one relation's schema (--side, --list, --json)
lightbytes recon schema  compare two schemas (differences only; --all for the rest)
lightbytes recon keys    membership by key, merge-joined in constant memory
lightbytes recon rows    whole rows by digest (--explain names the columns)
                         --at-rest / --on-lag recheck compare against a LIVE pipeline:
                         wait for the sink watermark to reach the source position seen
                         at scan start, then label what resolved as lag and what
                         survived as drift. Both need a pipeline, not two bare URIs
                         --out FILE writes every difference; --max-diffs only bounds
                         what is printed, never what is written
lightbytes recon metrics count/distinct/nulls/sum/min/max, plus declared queries
lightbytes serve         control plane: dashboard + JSON API on 127.0.0.1:7644
lightbytes jobs|start|stop   CLI clients of that same API

Endpoints: postgres, mysql, clickhouse, csv/tsv **and parquet** built in, plus
json, xlsx and **iceberg** when `libduckdb` can be `dlopen`'d. `parquet://` reads
through this project's own reader — the one built for the Iceberg sink — so the
static musl binary, which cannot `dlopen` anything, can reconcile Parquet
including the S3 sink's own output. Its scope is that reader's: flat schemas,
PLAIN, uncompressed or zstd. SNAPPY (parquet-mr's and DuckDB's default) and
dictionary encoding (pyarrow's default for strings) are refused **by name**, and
fall back to DuckDB on a dynamic build with the reason on stderr. An `[sink.iceberg]`
pipeline reconciles with no extra config: the bucket, prefix, namespace, table,
endpoint and credentials all come from the sink block. A file has no types and no key concept,
so it adopts the other side's — `parquet:///data/orders.parquet` against a table
Just Works, and the report says what was adopted. `--keyless` compares as
multisets; file and keyless sorts spill to disk rather than being held in memory.
`--emit-repair-sql` prints statements and never runs them (invariant 6).
```

`inspect` and `recon schema` take `--left`/`--right` URIs and need no config file
at all; with one, they default to the pipeline's source and sink.

**The control plane (DESIGN §18)** is one more verb, not a second product.
`serve` supervises the other verbs as **child processes** — a pipeline that
aborts must not take the dashboard with it, and hard-kill-then-resume is already
the most exercised path here. The JSON API is the contract; the embedded
dashboard and the new CLI verbs are equal clients of it, and it is the API the
rig tests. Its SQLite state is **non-authoritative by rule**: no watermark, no
position, no slot state, ever — every replication fact is read live from the
destination on the request that renders it. Both axes are driven from it:
ingestion *and* reconciliation are jobs of the same shape.

Per-milestone status lives in DESIGN.md §14 — keep it honest when you ship.

## Build

Needs CMake ≥ 3.25, a C++23 compiler, libpq, OpenSSL, libcurl, zstd, SQLite3.

```sh
cmake -B build                    # macOS: -DPostgreSQL_ROOT=$(brew --prefix libpq)
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Options: `-DLB_SANITIZE=address|thread`, `-DLB_FUZZ=ON`, `-DLB_STATIC=ON`.

`-DLB_STATIC=ON` needs musl (Alpine); it produces an ~11 MB stripped binary with
no shared library dependencies (measure Release + stripped — a default build is
several times that, and comparing the wrong one against the < 50 MB target reads
as a regression that is not there). Nothing is vendored — every dependency has a static archive
in Alpine. CI builds it in a container and then runs rigs against it on the
runner, because a fully static musl binary runs on glibc hosts too:

```sh
docker run --rm -v "$PWD":/src -w /src alpine:3.20 sh -c '...; cmake -B build-static -DLB_STATIC=ON; cmake --build build-static -j'
```

Optional verification venv. Every differential in the unit suite runs through it — pyarrow
reads the Parquet, fastavro the Avro, pyiceberg the Iceberg metadata and its bound
encodings, pyjwt the JWTs. Tests *skip*, not fail, without it, and a missing **module**
skips the same way a missing venv does:

```sh
python3 -m venv /tmp/lbverify && /tmp/lbverify/bin/pip install \
  pyarrow pyjwt cryptography fastavro "pyiceberg[pyarrow]"
```

CI installs all of them and then asserts they import, so a skip there means the venv step
regressed rather than that the check is optional.

## Testing

Two tiers, and both matter:

- **Unit** (`tests/`, ~532 cases) — a dependency-free harness in `lb_test.hpp`.
  `LB_TEST(name)` registers, `LB_CHECK(expr)` asserts.
- **Integration rigs** (`tests/integration/*.sh`) — real Postgres in Docker.
  These are where the real bugs have been found; every bug fixed so far came
  from a rig, or from writing one.
- The **pipeline loop is now injectable** (`run_pipeline_loop(ISource&, ISink&, …)`),
  so its ordering rules — apply before acknowledge, never advance while the source
  holds rows — are unit-tested against fakes in `tests/test_pipeline_loop.cpp`. A
  rig only sees the outcome, so it cannot tell a correct order from a lucky one;
  put loop-ordering assertions here and end-to-end equality in a rig.

```sh
for r in check cdc snapshot ddl heartbeat resync invalidation upgrade s3 clickhouse iceberg recon_schema recon_data recon_canonical control; do tests/integration/run_${r}_rig.sh ./build/lightbytes; done
PG_VERSION=13 tests/integration/run_cdc_rig.sh ./build/lightbytes   # oldest supported
for r in cdc snapshot purge resync control; do tests/integration/run_mysql_${r}_rig.sh ./build/lightbytes; done
```

CI runs everything across PG 13/14/15/16/17, plus ASan/TSan, libFuzzer runs on
the pgoutput, JSON and MySQL protocol parsers, and a fully static musl build that the rigs are
then run against. Nothing is parked.

### How to test here

Prove behaviour against something independent, never against your own
expectation:

- Parquet output is validated by **pyarrow reading it back**, not by asserting
  on bytes I chose.
- The JWT is validated by **pyjwt**, not by re-implementing the check.
- SigV4 is checked against **AWS's published `get-vanilla` vectors**.
- Replication correctness is `md5(source) == md5(target)`, after hard kills.

When a rig fails, suspect the code before the test. When a *test constant*
disagrees with the code, verify the constant independently first — I once
declared a correct SigV4 implementation broken because I'd misremembered the
expected signature.

A test that cannot fail is worse than no test: the snapshot resume rig was
initially vacuous (the snapshot finished before the kill), so it now asserts
that the kill actually interrupted something.

## Invariants — do not break these

1. **The destination is the sole authority on what it has durably applied.**
   The slot advances only to what a sink has committed. `confirmed_flush_lsn`
   is never trusted for dedup: slot state persists only at checkpoints and can
   rewind after a publisher crash.
2. **Data and its progress record commit together.** Watermarks go in the same
   transaction as the rows; snapshot partition completion goes in the same
   transaction as the COPY. Every dual write here has already caused a bug —
   twice.
3. **Three cell states, never two.** NULL ≠ unchanged-TOAST ≠ empty. Collapsing
   unchanged-TOAST into NULL silently overwrites real data. This is why
   `CellState` exists and why the MERGE carries an unchanged-mask.
4. **A batch never contains a partial transaction.** Size/time triggers arm a
   pending seal; the seal fires at the next commit boundary. This is the
   mechanical basis of prefix consistency.
5. **Recovery is the startup path.** No special recovery mode. Read watermarks,
   resume, drop everything at or below them. Exercised on every single run.
6. **Never destroy user data on our own initiative.** A column dropped at the
   source stays on the destination. Row-skipping on load is opt-in, never
   default (`ON_ERROR = ABORT_STATEMENT`).
7. **Two regimes: tail and drain.** Sizing is a function of observed slot lag,
   not a constant. Constants tuned for steady state become the ceiling during
   catch-up — which is exactly when WAL is piling up on the customer's primary.

## Things that will bite you

- **pgoutput option availability is version-gated.** `binary`, `messages`,
  `streaming` are PG14+. Sending an unknown option aborts the stream in the
  plugin startup callback with a confusing error.
- **Inside a stream, every data message carries an xid prefix.** The parser
  needs the caller's stream state (`Pivot::in_stream()`) or it misreads the xid
  as the relation oid.
- **Feedback LSNs are sent as-is, never +1.** `walEnd` is already an
  end-of-record position; +1 can push `confirmed_flush` past a record boundary,
  and `START_REPLICATION` silently clamps up — so you skip data.
- **Never set `wal_sender_timeout=0`.** It suppresses server keepalives
  entirely and a caught-up pipeline hangs forever.
- **Snapshot partition plans are persisted, not recomputed.** They derive from
  `relpages`/`reltuples`, which autovacuum moves; re-planning on resume
  produces different ranges than the ones recorded as done.
- **A hard-killed predecessor holds the slot for a few seconds.** The pipeline
  retries `START_REPLICATION` on "is active for PID" — that retry is what makes
  crash restart hands-free.
- **Rigs use fixed host ports, so ad-hoc debugging containers collide with them.** A leftover
  container holding a rig's port made the heartbeat, invalidation and S3 rigs all fail at startup
  with a docker networking error that looks nothing like a port conflict. `docker rm -f -v $(docker
  ps -aq)` before a regression run, or the failures read as a code regression. The rig ports are
  env-overridable (`SRC_PORT`, `DST_PORT`, ...) if two runs must overlap.
- **A rig port must stay below 32768, because the ephemeral range starts there.** The rigs were
  on 54xxx and 33xxx, which is inside the kernel's ephemeral range on *both* platforms — 32768+
  on Linux, 49152+ on macOS. So any outbound connection on the host (a registry pull, apt, curl)
  can be holding a rig's port at the moment docker tries to bind it, and the container start dies
  with `address already in use` naming a port nothing is listening on. This is not the leftover-
  container case above and `docker ps` shows nothing: it failed the recon-data rig on one CI
  matrix entry and the DDL rig on another, at random, and reads as a docker fault rather than as
  a port choice. Everything is now on 15xxx/13xxx and CI asserts the rule, because the next rig
  added will copy an existing one's port block.
- **`docker rm -f` without `-v` leaks the container's data volume, and the suite dies of
  it.** Every rig creates an anonymous volume for its Postgres or MySQL data directory.
  416 of them, 34.5 GB, was enough that every rig started failing with "postgres never
  became ready" — which reads as a broken pipeline, not a full disk. All the cleanup traps
  now use `docker rm -f -v`. If rigs start failing at startup en masse, check
  `docker system df` before the code.
- **`pg_isready` lies during initdb.** It can succeed against the temporary
  bootstrap server before the target database exists; rigs query the database.
- **Querying the database is not enough either — the probe has to go over TCP.** Both
  entrypoints initialise behind a temporary server that is deliberately unreachable on the
  port: Postgres starts it with `-c listen_addresses=''`, MySQL with `--skip-networking`
  (read them, don't infer them — the flags are right there in
  `/usr/local/bin/docker-entrypoint.sh`). A `docker exec psql`/`mysql` probe goes over the
  unix socket, so it is answered by a server that is about to be shut down and replaced,
  seconds before anything answers on the port the pipeline connects to. The window is real
  and one-sided: it cost live-check(17) a `[sink_connectivity] server closed the connection
  unexpectedly`, and later killed the recon-canonical rig six seconds after startup with no
  error text at all. Every rig now probes with `psql -h 127.0.0.1` / `mysql --protocol=TCP`.
  A fast developer machine flips both at once and cannot show you this.
- **"Caught up" is not "nothing pending".** The pivot can hold committed rows in
  an unsealed batch, and a streamed transaction can sit in per-xid staging —
  neither shows up in the sink's pending list, and in both cases
  `in_transaction()` is false. Anything that reports a flush position (idle
  advance, watermark persistence) must check `Pivot::buffered_rows()` too, or the
  slot can advance past rows that exist only in memory.
- **libstdc++ gates `<expected>` on `__cpp_concepts >= 202002L`, not on
  `__cplusplus`.** clang-18 reports `__cpp_concepts` as 201907L with
  `__cplusplus` already at 202302L, so every header in the project fails to
  compile under it; clang-19 reports 202002L. This cost two wrong fixes aimed at
  `--gcc-install-dir`, because a plausible cause was written down without being
  printed. When a toolchain "cannot see" a library feature, dump the macros
  (`clang++ -std=c++23 -dM -E -x c++ /dev/null`) before theorising. libc++ is not
  an escape either: libFuzzer's prebuilt runtime is linked against libstdc++.
- **`-static` needs `CMAKE_FIND_LIBRARY_SUFFIXES ".a"` set before any
  `find_package`.** They cache whichever file they find first, and a single `.so`
  in the link line fails the whole link with "attempted static link of dynamic
  object". That error was read for a whole milestone as "Alpine has no libpq.a"
  — it has one. Static archives also carry no dependency information, so the
  transitive closure comes from `pkg_check_modules`' `_STATIC_LDFLAGS`, not a
  hand-written list.
- **Built-in function signatures change between versions.** PG17 added a fourth
  `flush` parameter to `pg_logical_emit_message`, so
  `has_function_privilege(..., 'pg_logical_emit_message(boolean,text,text)', ...)`
  raises there rather than returning false. Look functions up by name in
  `pg_proc`. A preflight that only warns will happily ship a raw server error as
  its detail, which is why the check rig now fails on `ERROR:` in any detail.
- **`pg_replication_slots`' invalidation column moved, and asking for the wrong
  one errors rather than degrading.** `invalidation_reason` is **PG17**; PG16 has
  `conflicting`; PG13–15 have neither and say only `wal_status = 'lost'`. This
  was gated at PG16 and broke `status` and `doctor` outright on PG16 for as long
  as no rig ran them — which is why the invalidation rig now does, in both the
  healthy and the invalidated state. One shared
  `invalidation_reason_expr()` builds the expression. Also: PG16's `conflicting`
  is documented as being about recovery conflicts but is observably true for a
  WAL-removal invalidation too, so do not report it as a cause.
- **`RENAME TO` does not rename indexes, and `SET SCHEMA` takes them with it.**
  A table swap that only renames leaves the shadow's `rs_<oid>_pkey` sitting on
  the operator's table and marches the old `<table>_pkey` into whatever schema
  you parked the old table in — where the next swap collides with it. Constraint
  names have to be moved deliberately. The resync rig asserts the swapped-in
  table kept its original primary key name, because this failed exactly once.
- **The live pipeline's watermark can be frozen by locking its `apply_progress`
  row** — it cannot advance without committing data through that row, which is
  invariant 2 used as a synchronisation primitive. Take the table lock FIRST
  though: an apply transaction already in flight holds the table and is on its
  way to the row, so grabbing the row first deadlocks against it.
- **A resync's sink drops most of the stream, and the position it records for the
  dropped part must still be in the source's own space.** `PostgresSink::apply`
  has a path for "this apply group contains nothing of mine" — reached almost
  only during a resync, where every published relation arrives and all but one
  are filtered out. It recorded a bare `Position::pg(stream_watermark)` whatever
  the source was, so a MySQL resync tried to write a `pg_lsn` over a
  `mysql_binlog` watermark and the kind guard killed the catch-up. It needs the
  live pipeline to touch *another* table inside the catch-up window, so it fires
  on a loaded CI runner and not on a laptop; the rig now forces the condition
  with a writer that touches only the unresynced table. Third instance of the
  same root cause — a position is a number *plus the space it lives in*.
- **Never compare positions of different kinds, and never store one where another is
  expected.** A MySQL binlog ordinal written into `apply_progress.last_applied_commit_lsn`
  reads back as a Postgres LSN, and the sink's replay guard then drops every row whose
  ordinal is below it — silently, reporting `rows_applied=0` and no error. `Position`
  carries its kind for exactly this reason; the loop and the metadata row have to respect
  it, which they do not yet (see the gap list in docs/STATUS.md).
- **A binlog value decoder cannot be verified by reading it.** Three of the five bugs
  in the first version produced values that looked entirely reasonable — a date in the
  wrong century, a decimal with leading zeros, a time off by a fraction. The only test
  that finds these is decoding a value from the binlog and comparing it against the
  same value read through a text query, because the pipeline requires those two paths
  to agree: the snapshot reads rows with `SELECT` and CDC decodes them from the log.
- **The binlog checksum algorithm must be known before the stream starts.** MySQL
  sends an artificial ROTATE ahead of the FORMAT_DESCRIPTION event, so learning the
  algorithm from the format leaves the first event's trailer unstripped. Read
  `@@GLOBAL.binlog_checksum` up front. Related: a TABLE_MAP post-header length of 6
  means a **4-byte** table id (pre-5.1.4); modern servers say 8 and use six bytes —
  the test reads backwards from what you would guess.
- **MySQL sends its greeting in the clear, so TLS upgrades an existing socket.**
  The first response carries only the capability block — no user, no password — and
  the credentials go over the encrypted channel afterwards. That is why
  `net::Stream` exists: the protocol is written once against bytes and the same
  connection changes underneath it. Related: `caching_sha2_password` falls back to
  sending the password in cleartext when the server's cache misses, so without TLS
  this client refuses instead (RSA key exchange is deliberately not implemented).
- **A sink that replaces whole rows cannot be handed an unchanged-TOAST
  placeholder.** ReplacingMergeTree has no read-modify-write: the placeholder row
  wins the version comparison and the merge discards the row holding the real
  value — silently, whenever a background merge happens to run, so `SELECT` looks
  right until it doesn't. The ClickHouse sink therefore resolves every masked cell
  *before* inserting (batch-scoped backfill, then one `FINAL` point lookup per
  relation, then a loud error) and never lets a placeholder land. Any future sink
  without per-column merge semantics inherits this.
- **A big value is not a TOASTed value: Postgres compresses before it moves
  anything out of line.** `repeat('bio-', 600)` is 2400 characters that store in
  **41 bytes** and stay in the main tuple, so the walsender resends the whole
  value on every UPDATE and `unchanged-toast-datum` never appears. The CDC rig's
  TOAST phase was built on exactly that value, which is why the three-state cell
  machinery had no integration coverage for the project's whole life — and why a
  dedup bug that wrote NULL over TOASTed columns survived. Fixtures must use
  incompressible filler (hex digest soup — `tests/integration/run_cdc_rig.sh` has
  a `big_text()` helper), and the rig now asks `test_decoding` whether the
  walsender really reports `unchanged-toast-datum` before trusting the phase.
- **Per-PK dedup cannot just keep the last row.** An unchanged-TOAST cell means
  "whatever the destination already holds", which is only true if nothing
  collapsed away in the same apply group changed that column. `dedup_staged_rows`
  therefore carries a per-cell source forward from superseded rows. Any future
  dedup — the ClickHouse sink's per-PK collapse, MySQL's `binlog_row_image=MINIMAL`
  — inherits this hazard.
- **Positions of different kinds must never be compared, and a persisted position must
  carry its kind.** A MySQL binlog ordinal written into the `pg_lsn` watermark column read
  back as `0/5FA` and satisfied the sink's replay guard for every real ordinal below it:
  `frames=14217 rows_applied=0`, exit 0, no error anywhere. `Position::as_lsn()` still
  answers `Lsn{0}` for a foreign kind, so anything that calls it must already know the kind
  is `pg_lsn` — the S3 and ClickHouse sinks refuse a non-Postgres source by name rather
  than rely on that.
- **A MySQL position is an ordinal *plus* a GTID set, and the ordinal must pack the binlog
  file sequence.** `BinlogStream::position()` is a within-file byte offset; on its own,
  offset 100 in a new file sorts below offset 5000 in the old one and the replay guard
  discards live rows. Use `ordinal()` (`file_sequence << 40 | offset`). Any rig meant to
  exercise this needs `max_binlog_size=4096` — the default 1 GiB never rotates.
- **The binlog is server-wide, so an empty `tables.include` would mean the whole server.**
  Harmless for Postgres, where the publication constrains it. For MySQL it selects
  `mysql.time_zone` and dies on an ENUM disguised as a STRING. Config validation requires
  the list, and `MySqlSource::selected` never selects a system schema whatever the patterns
  say.
- **Every MySQL commit boundary must record its GTID, including ones that stage no rows.**
  A Query event that is not BEGIN/COMMIT is an implicit commit (all DDL), so skipping it
  leaks its GTID into the next transaction's record and leaves holes in the applied set —
  and MySQL resends everything in a hole on *every* restart. With most tables unselected,
  that is the bulk of the binlog.
- **`gtid_purged ⊆ applied` is the resume condition, and the plausible opposite is wrong.**
  The server must send everything in `executed - applied`; if any of that is purged it is
  gone and MySQL refuses the dump. Whether transactions we *already hold* were since purged
  is irrelevant. Cross-check any change here against the server's own
  `GTID_SUBSET(gtid_purged, applied)` — the purge rig does, in both states.
- **Two MySQL dump connections cannot share a `server_id`.** The server evicts the older one
  the instant a second claims the same id, and the victim dies with error 1236 naming
  `server_uuid/server_id`. A resync's catch-up therefore uses the configured id with its high
  bit flipped — reserve both values — and two concurrent `run` invocations against one source
  will fight. Postgres has no equivalent because slot names distinguish the streams.
- **MySQL `TIME` is a signed duration, not a time of day.** −838:59:59 to 838:59:59, so it
  maps to `interval`; Postgres `time` rejects both the sign and anything past 24 hours.
- **`logical_type_from_pg` answers precision 0 for every temporal type, and that
  is not the same as zero fractional digits.** It is correct for the sinks it was
  written for, which render `timestamp` with no precision at all. Anything that
  *compares* precisions has to refine it from the typmod first (typmod is the fsp
  directly; -1 means Postgres' default of 6) — reading the 0 literally made a
  microsecond `timestamptz` against a MySQL `TIMESTAMP(3)` report **widening**
  when three digits are being dropped. An inverted verdict that reads as
  reasonable. `recon/endpoint_postgres.cpp` refines it locally rather than
  changing `pg_types`, whose answer three sinks depend on for DDL.
- **A MySQL collation name contains a charset; a Postgres one does not.** MySQL
  names collations `<charset>_<rest>`, so `latin1_bin` really does tell you the
  bytes. Postgres names *locales* — `en_US.utf8` — and splitting that on the
  underscore yields `en`, which compares unequal to `utf8mb4` and made every
  ordinary cross-engine text key emit a false charset warning. Encoding is a
  database-wide property in Postgres, not a column one. For a reconciliation
  tool this class of bug is the worst kind: a false positive trains the operator
  to ignore the tool, after which it is worse than absent.
- **`information_schema` reports `NUMERIC_SCALE` as NULL for temporal columns.** The
  fractional-second precision is in `DATETIME_PRECISION`. Reading it from `scale` silently
  gives 0, and the snapshot then copies every `DATETIME(3)` as whole seconds while CDC
  renders it correctly — the two halves of the pipeline disagreeing about the same row. The
  snapshot rig catches it only because it rewrites every row over CDC afterwards.
- **A catalog-assigned location is not known until the catalog says so.** `RestCatalog` creates a
  table and the *catalog* decides where it lives, so `table_location()` is empty until a re-read.
  Composing a path from an empty location produced data files recorded as `/data/x.parquet` —
  written to the right place, referenced from nowhere, and only reported when a reader tried to
  open one. The filesystem catalog derives its location from the bucket and never had the problem,
  which is why only the REST path broke.
- **Iceberg is the only object-store sink that accepts a non-Postgres source.** S3 and ClickHouse
  refuse by name because their keys and progress records are Postgres-LSN-shaped; the Iceberg sink
  keeps the watermark's kind in the snapshot summary and compares on `ordinal()`, so MySQL works
  and is rig-verified.
- **The static binary's documented size is Release + stripped.** 9.4 MB now. A default (no
  `CMAKE_BUILD_TYPE`) static build is 78.9 MB and Release-unstripped is 26.5 MB — measuring either
  of those against the < 50 MB target reads as a catastrophic regression that is not there.
- **`key_indices()` returns by value, so `begin()`/`end()` on two calls are different
  containers.** Building a vector from that pair is undefined behaviour and aborts. Bind it to
  a local first. Several accessors on `RelationInfo` compute rather than return references —
  check before taking iterators.
- **A sink that bills per statement cannot take the default idle-watermark interval.**
  On-demand BigQuery charges ~10 MB minimum per query, so the pipeline's ~10s idle advance is
  ~86k billed queries a day on an idle pipeline. `ISink::idle_watermark_interval()` exists for
  this and defaults to 10s; lengthening it is a cost decision, never a licence to report
  success without persisting.
- **`information_schema.TABLES.TABLE_ROWS` is not a foundation.** It is an InnoDB sampling
  estimate and reads 0 or a fraction of the truth on a freshly loaded table. Two different
  uses of it in snapshot chunking both degenerated to one giant partition. Chunk from the
  key span, which is exact: a unique key means a range of width W holds at most W rows, so
  a step of `rows_per_partition` is a hard bound needing no statistics at all.
  **Corollary for anything that predicts the partition count:** it is a function of the key
  span, not of the row count, so `rows / rows_per_partition` is not it. 20100 rows spanning a
  million keys is 502 partitions where that formula says 12. The MySQL snapshot rig used the
  formula as the upper bound of its "some partitions done, not all" kill condition, which made
  the condition false for most of the run — so a poll that first landed past it could never
  fire, and the phase reported "the snapshot could never be caught mid-flight" while the
  snapshot was still going. Read the real bound from `lightbytes.snapshot_plan`, which is
  persisted for exactly this reason. Watch for the shape generally: a rig that reports its own
  window as the problem is often computing the window wrong.
- **Grep build output for `warning:` as well as `error:`.** `-Wall -Wextra` is on, and a switch
  missing an enum case, a stored-but-never-read member, or a sign-compare are all reported — but a
  filter of `grep -E "error"` throws them away. An unused private field in particular is worth
  reading as a question: `mysql::Conn::cls_` was assigned from `login()`'s parameter and never used,
  which meant the query path hard-coded `sink_apply` and a MySQL **source** refusing a SELECT exited
  17, telling a script the destination had rejected a batch. An `ErrorClass` value IS the exit code.
- **Provoking the error you mean to test is most of the work.** Revoking SELECT to force a MySQL
  query error instead fails on `FLUSH TABLES WITH READ LOCK`, which the snapshot wraps with its own
  class — so the assertion passed with the bug still in. `snapshot --no-lock`, plus INSERT granted so
  the table stays visible in `information_schema`, reaches the actual query path. And restore only
  what you revoked: taking INSERT back afterwards broke every later phase of the rig.
- **Iceberg's manifest-entry status is `0 = EXISTING, 1 = ADDED, 2 = DELETED`.** The order is not
  the intuitive one, and guessing 0 = DELETED inverted the whole copy-on-write path: the files a
  commit removed stayed live, the files it kept vanished. It hid well because the manifest's own row
  counts were computed from the same wrong constants and therefore agreed, and the rig's check was
  written from the same assumption. Only comparing the table against the source caught it. There is
  now an `EntryStatus` enum and no literal anywhere; the rig asserts on pyiceberg's status **names**.
- **A negative control is worthless when the test names the constant symbolically.** Flipping the
  `EntryStatus` values flips the code and its unit tests together, so they stay self-consistent and
  pass. Only the rig — comparing against pyiceberg's own enum and against Postgres — fails. When a
  control comes back "nothing failed", ask whether the test and the code share the mistake before
  concluding the coverage is missing.
- **Changing a written Avro record's field list breaks every file already written.** `AvroReader`'s
  check is order- and count-sensitive on purpose, so adding the two bound maps to `data_file` did not
  make old manifests lose their bounds — it made them fail to parse. And the Iceberg sink reads
  manifests on every apply in every mode, so an in-flight table would have died with a decode error.
  Decide which shape a file is from **its own declared schema**, not by trying one and catching the
  error: an error string is not a contract.
- **Parquet carries two annotation systems and a file may have only one.** pyarrow writes a
  timezone-naive `timestamp('us')` with the modern `LogicalType` and **no legacy
  `ConvertedType`**, so a reader that consults only the legacy one calls the column a bare INT64
  and renders `1785258123456789` — a plausible number, on a file every other tool reads correctly.
  Read both, treat `LogicalType` as authoritative (v2 does), and apply the by-name refusals to
  both. Corollary for the refusals: MILLIS/NANOS timestamps, unsigned integers and dictionary
  encoding must be refused rather than approximated, because each decodes into a plausible value
  — nanos-as-micros is a date in 1970, `UINT_64` as signed is a large negative.
- **A negative control that changes only names proves nothing in a positional format.** Swapping
  two adjacent same-type fields in an Avro or Parquet field list leaves the bytes read in the same
  order, so the "broken" build passes and the control reads as a coverage gap that is not one. The
  control has to change which bytes are read: swap the positional constants, not the labels. The
  same trap in reverse: a manifest whose data- and file-sequence numbers are equal cannot tell you
  whether the reader took the right one, so the fixture has to make them differ.
- **Checking that a field name appears somewhere in a schema is not a check.** `AvroReader` did
  exactly that, and every manifest Spark writes declares the optional statistics fields ours omits
  — so such a file passed and then decoded positionally, reading `record_count` out of
  `column_sizes`. The guard has to be order- and count-sensitive, and the field-name walk has to
  be depth-aware, because `manifest_entry.data_file` is a nested record with its own `name` and
  `fields` keys.
- **A silently regenerated stub build directory makes every test result a lie.** A concurrent
  `cmake` in the shared checkout left `build/Makefile` at 4 KB with no targets; `cmake --build`
  then exited 0, printed nothing, and every subsequent run tested a stale binary — including test
  counts that stayed suspiciously constant while tests were being added. If the test count does
  not move after adding a test, check `ls -la build/Makefile` and the binary's mtime before
  debugging the test.
- **A listening socket a child inherits keeps the port bound after the parent dies.**
  `serve` spawns jobs, and without `FD_CLOEXEC` on the listen fd every one of them
  held the control socket — so a killed-and-restarted `serve` could not rebind and
  reported `Address already in use` while pointing at nothing an operator would think
  to look at. `SO_REUSEADDR` does not help: the socket is not lingering, it is still
  genuinely open in the child. Any fd created in a process that later `exec`s
  something needs this, and the accepted connections need it too.
- **A pipe reaches EOF when the *last* writer closes it, and children inherit stdout.**
  So a grandchild outliving a job holds the job's pipe open, and a supervisor that
  finalises only on EOF displays a dead job as running for as long as the grandchild
  lives. This is reached by the ordinary stop path, not an exotic one: SIGTERM kills the
  shell and the `sleep` it already started carries on holding the pipe. Draining after
  the reap is therefore bounded (2s) rather than open-ended.
- **A piped fd nobody reads is a deadlock, not a discarded stream.** `spawn(..., {stdio:
  ["ignore","ignore","pipe"]})` and no `on("data")` handler gives the child a 64 KiB buffer and
  then blocks it forever. Headless Chrome is chatty on stderr (GPU, vulkan, fontconfig), so
  `browser_check.js` could block it *before* it wrote `DevToolsActivePort` — surfacing as
  "chrome never reported a debugging port", which reads as a slow start and is not one. Drain
  it (bounded) rather than switching to `"ignore"`: what the child said on stderr is the only
  evidence available when the launch really does fail.
- **`echo "$x" | grep -q` under `set -o pipefail` can report the opposite of the truth.**
  `grep -q` exits the instant it matches, so the writer can die of EPIPE — and pipefail then
  makes the PIPELINE non-zero *even though the match succeeded*. `|| fail` becomes a false
  failure, and, worse, `&& fail` becomes unreachable, so a negative assertion silently stops
  being able to fire. The rigs use `grep … <<<"$x"` throughout: a herestring has no pipe and
  no reader to close it. (This was found while chasing a control-rig failure whose cause is
  still not established — removing the mechanism is not the same as having reproduced it, and
  the rig now prints the HTTP status and body size so the next occurrence is diagnosable.)
- **A process signalled before it installs its handler dies of the default disposition.**
  `posix_spawn` returns as soon as the child exists, which is well before a shell has run
  `trap` or before `lightbytes run` reaches its `std::signal` calls. Any test that
  signals a job must first wait for the job to *say* it is ready — waiting for the pid is
  waiting for the wrong fact, and the resulting test passes or fails on scheduling while
  appearing to prove something about escalation.
- **`LB_CHECK` records and continues, so it does not guard the line after it.**
  `LB_CHECK(v.size() == 2)` will not stop the next line reading `v[1]` of an empty
  vector, and the segfault takes every later test's result with it — the binary exits 139
  having reported nothing, so a test that correctly caught a bug reads as a broken
  harness. Use **`LB_REQUIRE`** in front of anything you then dereference, index or
  unwrap. The runner flushes each test's name before running it for the same reason:
  without that, buffered output makes the crash appear several cases earlier than it is.
- **SQLite is in the build now, and it is non-authoritative by rule.** Only the control
  plane uses it (DESIGN §13, §18.4): no watermark, no position, no slot state, no
  partition ledger — ever. It is not vendored, and that was measured rather than assumed:
  Alpine's `sqlite-static` ships `libsqlite3.a`. Note the imported target was renamed —
  `SQLite::SQLite3` up to CMake 3.30, `SQLite3::SQLite3` after — so `CMakeLists.txt` binds
  whichever exists; hard-coding either one breaks Alpine or macOS.
- **A DOM-level check cannot see CSS, and the dashboard's bugs all lived there.**
  Running the page's script under node proves its render functions survive real
  payloads; it cannot see that `.hidden` (specificity 0-1-0) loses to
  `label.field` (0-1-1) and hides nothing, that a grid item is `min-width: auto`
  and so pushes the page wider than the viewport whatever `overflow-x` the panel
  inside it declares, or that `prefers-color-scheme: dark` never matched. All
  three shipped, none threw, and the class was added correctly every time. Use
  `tests/integration/tools/browser_check.js` (headless Chrome over CDP, no npm)
  and **look at the screenshots** — it writes them for that reason. Headless
  Chrome also reports `prefers-color-scheme: dark` by default, so a run that does
  not emulate a scheme explicitly measures dark twice and concludes the two are
  identical.
- **A position is a number plus the space it lives in — and `PipelineStatus` has
  a field for each.** `current_wal_end` must be directly comparable to
  `sink_watermark`, so for MySQL it is the packed `binlog_ordinal(file, offset)`
  and not `SHOW MASTER STATUS`'s bare within-file offset. It held the offset for
  a long time and nothing noticed, because nothing compared them; the first
  consumer that did would have decided a rotating pipeline was ahead of its own
  source. Fourth instance of this root cause.
- **"Caught up" for recon means the watermark reached the END OF THE SOURCE'S
  LOG, which needs a pipeline that is running.** `--at-rest` against a stopped
  pipeline can never be satisfied: any WAL at all — a stray statement, autovacuum
  — moves the end while nothing consumes it. That is correct behaviour and the
  refusal says so, but a rig phase written as "stop the pipeline, then expect
  --at-rest to pass" fails for that reason and looks like a product bug.
- **Do not let a report claim more than its evidence.** `--recheck` sleeps for a
  guessed number of seconds; a difference that resolves meanwhile has not been
  shown to be replication lag. Only `--on-lag recheck`, which watches the
  watermark reach the position captured at scan start, licenses that word — and
  it is the word an operator uses to close an alert. `RecheckOutcome` carries
  `watermark_confirmed` so the rendering cannot drift from the evidence.
- **A consistent scan must be released before any recheck.** The Postgres scan
  runs in one `REPEATABLE READ READ ONLY` transaction so a row moving across a
  page boundary is not reported as a difference. A recheck inside that same
  snapshot re-reads the same bytes and can only ever answer "still differing",
  which silently turns the lag-versus-drift verdict into a constant. `--explain`
  belongs *inside* it; everything after belongs outside.
- **pgoutput's empty-transaction behaviour is version-dependent.** PG13/14 send
  Begin/Commit for a transaction with nothing published in it; PG15 started
  skipping them (and sends a keepalive instead). Anything that reasons about "the
  publication is quiet" behaves differently on either side of that line — the
  heartbeat sidesteps it by watching the LSN `pg_logical_emit_message` returns
  rather than the message coming back.

## Style

Match the surrounding code. Notable habits:

- Comments explain **why**, especially when the reason is non-obvious protocol
  behaviour or a bug we already hit. Don't narrate what the code says.
- `std::expected<T, Error>` for anything fallible. Errors carry an
  `ErrorClass` from the taxonomy in `error.hpp`; its exit codes are an
  operational contract (scripts match on them) — append, never renumber.
- Fallible work returns errors; only genuinely-ignorable calls get `(void)`.
- Google style, 100 columns, `.clang-format` is in the repo.

## Working agreements with Giang

- **Q&A goes in `docs/qa/Q&A-{date}.md`** as well as in chat — it's a learning
  log. One file per day, append each question as its own section.
- **Don't commit unless asked.** Push when asked.
- **Evidence before assertions.** Don't claim something works without having
  run it. If something can't be verified, say so plainly and mark it — that is
  why the Snowflake sink carries an EXPERIMENTAL banner rather than a clean
  bill of health.
