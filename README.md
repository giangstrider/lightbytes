# LightBytes

**A single-binary, C++ data-movement engine.** Postgres WAL CDC + parallel snapshot → Postgres and Snowflake — built to be to data movement what DuckDB is to analytics: one small static binary, TB-scale replication on a single machine, larger-than-memory by design, true streaming semantics.

> **Status: M0 (harness) complete.** Design is done — see [DESIGN.md](DESIGN.md). `lightbytes check` runs live preflights against Postgres 13–17 (wal_level, replication privilege, publication coverage, replica identities, slot capacity, WAL-retention advice, sink connectivity). Replication itself lands in v0.1.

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

Options: `-DLB_SANITIZE=address|thread`, `-DLB_FUZZ=ON` (clang/libFuzzer), `-DLB_STATIC=ON` (musl).

Live-Postgres integration rig (Docker required):

```sh
PG_VERSION=17 tests/integration/run_check_rig.sh ./build/lightbytes
```

## Documents

- [DESIGN.md](DESIGN.md) — the full v1 architecture (data plane, exactly-once semantics, sinks, roadmap)
- [docs/research/](docs/research/) — research digests, architecture proposals, synthesis
- [docs/qa/](docs/qa/) — design Q&A log (scaling, fault tolerance, semantics, performance audit)
