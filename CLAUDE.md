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

Full architecture: [DESIGN.md](DESIGN.md). Research behind it:
[docs/research/](docs/research/). Design Q&A log: [docs/qa/](docs/qa/).

## Current state

Postgres → Postgres works and is rig-verified on PG 13–17. Snowflake is
**experimental** (see the caveat in `src/lb/sink/snowflake.hpp`).

```
lightbytes check         12 preflights against source and sink
lightbytes setup-source  create/reconcile publication (+ PG15 column lists)
lightbytes snapshot      parallel CTID load (--resume, --workers, --rows-per-partition)
lightbytes run           stream CDC; /metrics + /healthz on 127.0.0.1:7644
lightbytes resync        rebuild one table into a shadow and swap it in, pipeline live
lightbytes status        slot health, watermark, lag
lightbytes doctor        findings with remediation; exit code by severity
```

Per-milestone status lives in DESIGN.md §14 — keep it honest when you ship.

## Build

Needs CMake ≥ 3.25, a C++23 compiler, libpq, OpenSSL, libcurl, zstd.

```sh
cmake -B build                    # macOS: -DPostgreSQL_ROOT=$(brew --prefix libpq)
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Options: `-DLB_SANITIZE=address|thread`, `-DLB_FUZZ=ON`, `-DLB_STATIC=ON`.

`-DLB_STATIC=ON` needs musl (Alpine); it produces a ~6 MB binary with no shared
library dependencies. Nothing is vendored — every dependency has a static archive
in Alpine. CI builds it in a container and then runs rigs against it on the
runner, because a fully static musl binary runs on glibc hosts too:

```sh
docker run --rm -v "$PWD":/src -w /src alpine:3.20 sh -c '...; cmake -B build-static -DLB_STATIC=ON; cmake --build build-static -j'
```

Optional verification venv (enables the pyarrow/pyjwt cross-checks — tests
*skip*, not fail, without it):

```sh
python3 -m venv /tmp/lbverify && /tmp/lbverify/bin/pip install pyarrow pyjwt cryptography
```

## Testing

Two tiers, and both matter:

- **Unit** (`tests/`, ~92 cases) — a dependency-free harness in `lb_test.hpp`.
  `LB_TEST(name)` registers, `LB_CHECK(expr)` asserts.
- **Integration rigs** (`tests/integration/*.sh`) — real Postgres in Docker.
  These are where the real bugs have been found; every bug fixed so far came
  from a rig, not from unit tests.

```sh
for r in check cdc snapshot ddl heartbeat resync invalidation; do tests/integration/run_${r}_rig.sh ./build/lightbytes; done
PG_VERSION=13 tests/integration/run_cdc_rig.sh ./build/lightbytes   # oldest supported
```

CI runs everything across PG 13/14/15/16/17, plus ASan/TSan, a libFuzzer run on
the pgoutput parser, and a fully static musl build that the rigs are then run
against. Nothing is parked.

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
- **`pg_isready` lies during initdb.** It can succeed against the temporary
  bootstrap server before the target database exists; rigs query the database.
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
