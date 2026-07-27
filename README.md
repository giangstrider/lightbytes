# LightBytes

**A single-binary, C++ data-movement engine.** Postgres WAL CDC + parallel snapshot → Postgres and Snowflake — built to be to data movement what DuckDB is to analytics: one small static binary, TB-scale replication on a single machine, larger-than-memory by design, true streaming semantics.

> **Status: Postgres → Postgres replication works.** Design is done — see [DESIGN.md](DESIGN.md). Shipped: live preflights (`check`), parallel CTID snapshot with per-partition resume (`snapshot`), CDC with exactly-once apply (`run`), automatic schema evolution, and slot/lag diagnostics (`status`, `doctor`). Verified on Postgres 13–17 including a chaos suite of hard kills. The Snowflake sink is **experimental**: its Parquet, JWT, SigV4 and SQL generation are unit-verified, but its HTTP paths have never run against a real account.

## Why

Existing EL tools pay for their architecture: Airbyte (containers per connector, JSON-per-record IPC — their own baseline was 23 MB/s), Debezium (JVM + Kafka, ~7k events/s, 8–10 GB heaps), Fivetran (5-minute lag by pricing tier). The research behind this design ([docs/research/](docs/research/)) shows columnar batching, binary protocols, and an in-process pipeline recover an order of magnitude — LightBytes starts there, in C++23, with no JVM, broker, or orchestrator.

## Build

Requires CMake ≥ 3.25, a C++23 compiler, and libpq (`apt install libpq-dev` / `brew install libpq`).

```sh
cmake -B build   # macOS with brew: add -DPostgreSQL_ROOT=$(brew --prefix libpq)
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/lightbytes check --offline --config config/lightbytes.example.toml
```

Options: `-DLB_SANITIZE=address|thread`, `-DLB_FUZZ=ON` (clang/libFuzzer), `-DLB_STATIC=ON` (musl — a ~6 MB binary with no shared-library dependencies; CI runs the rigs against it).

Live-Postgres integration rigs (Docker required):

```sh
PG_VERSION=17 tests/integration/run_check_rig.sh ./build/lightbytes     # preflights
PG_VERSION=17 tests/integration/run_cdc_rig.sh ./build/lightbytes       # CDC + hard kills
PG_VERSION=17 tests/integration/run_snapshot_rig.sh ./build/lightbytes  # parallel load + resume
PG_VERSION=17 tests/integration/run_ddl_rig.sh ./build/lightbytes       # schema evolution
PG_VERSION=17 tests/integration/run_heartbeat_rig.sh ./build/lightbytes # idle slot hygiene
PG_VERSION=17 tests/integration/run_resync_rig.sh ./build/lightbytes    # live table swap
PG_VERSION=17 tests/integration/run_invalidation_rig.sh ./build/lightbytes  # lost-slot recovery
```

## Usage

```sh
lightbytes check --config pipeline.toml         # 12 preflights against source and sink
lightbytes setup-source --config pipeline.toml  # create/reconcile publication (--dry-run)
lightbytes snapshot --config pipeline.toml      # parallel initial load (--resume, --workers N)
lightbytes run --config pipeline.toml           # stream CDC; /metrics on 127.0.0.1:7644
lightbytes resync --config pipeline.toml --table public.orders   # rebuild one table, swap it in live
lightbytes status --config pipeline.toml        # slot health, watermark, lag
lightbytes doctor --config pipeline.toml        # findings with remediation, exit code by severity
```

## New machine?

[docs/SETUP.md](docs/SETUP.md) has the full path from `git clone` to a running
replication demo. [docs/STATUS.md](docs/STATUS.md) lists what is verified,
what is not, and what to do next.

## Documents

- [CLAUDE.md](CLAUDE.md) — working context: invariants, testing philosophy, protocol gotchas
- [DESIGN.md](DESIGN.md) — the full v1 architecture (data plane, exactly-once semantics, sinks, roadmap)
- [docs/SETUP.md](docs/SETUP.md) — build, test, and run on a fresh machine
- [docs/STATUS.md](docs/STATUS.md) — verified vs unverified, open work, bug log
- [docs/research/](docs/research/) — research digests, architecture proposals, synthesis
- [docs/qa/](docs/qa/) — design Q&A log (scaling, fault tolerance, semantics, performance audit)
