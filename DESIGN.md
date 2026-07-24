# LightBytes — Design Document (v1)

**A single-binary, C++ data-movement engine. Postgres WAL CDC + parallel snapshot → Postgres and Snowflake. Built to be 10–100× lighter than Airbyte/Fivetran and as fast as the source allows.**

> Status: v1 architecture, pre-implementation.
> Supporting research digests: [docs/research/](docs/research/) (competitive analysis, protocol notes, SIMD budgets, architecture panel).

---

## 1. Why this tool

Existing EL tools are slow for three compounding reasons, none of which is essential:

| Tool | Architectural tax | Measured consequence |
|---|---|---|
| Airbyte (legacy) | Docker container per connector; every record JSON-serialized over stdout through an orchestrator (3+ ser/de passes); dbt normalization as a second warehouse pass | 23 MB/s baseline (their own number); 83 h for a 1.5 TB Postgres→Snowflake sync; 3 pods per concurrent sync |
| Airbyte (2025 rework) | Removed JSON-over-stdout, added Protobuf column arrays + Unix sockets | 110 MB/s — a 4–5× win purely from deleting IPC overhead |
| Debezium | JVM + Kafka Connect + brokers; single-threaded capture and snapshot; schema envelope per message | ~7 k events/s cap; 50 M-row snapshots take hours; 8–10 GB heaps; "4–6 FTEs to operate at scale" (Estuary) |
| Fivetran | Closed, MAR pricing, 15-min minimum sync on Standard | ~5-min CDC lag; unpredictable 10× cost jumps |
| PeerDB (closest prior art, Go/Rust) | Fast data plane, but Nexus + Flow + Temporal + catalog DB + UI to deploy | 1.5 TB→Snowflake in 5 h (16× Airbyte); 1 TB Pg→Pg in 1 h 50 m |

The consistent lesson: **per-record JSON with repeated field names and multi-hop serialization is the dominant tax; columnar batching, binary protocols, and in-process pipelines recover an order of magnitude.** Airbyte's own rework, PeerDB, and Supermetal (Rust+Arrow: 123 MB/s snapshot vs Debezium's 43 MB/s, on 2 GB RAM vs 8–10 GB) all converged on this independently.

LightBytes starts where they ended up, in C++, with no JVM, no broker, no orchestrator, no containers-per-connector — one static binary.

### Honest performance framing

Postgres logical decoding is **single-threaded per slot on the server**; the walsender typically sustains 100–300 MB/s of WAL. Client-side SIMD cannot raise that ceiling. Our claims are therefore:

- **Snapshot**: parallel CTID-range COPY saturates source network/disks (PeerDB plateaued ~8 workers). Target: ≥ 123 MB/s sustained (beat Supermetal's published run) on the same reproduction.
- **CDC**: the walsender is the bottleneck, not LightBytes. Target: one core of LightBytes absorbs a saturated walsender (0.5–1 GB/s/core end-to-end budget), ≥ 200 k rows/s applied into an indexed Postgres target on 8 vCPU, sub-minute lag into Snowflake at 5 k TPS.
- **Footprint**: < 2 GB RSS for TB-scale syncs. We publish **MB/s per core and per GB of RAM**, not headline GB/s — that's the axis where a C++ single binary honestly dominates.

---

## 2. Design principles

Derived from Polars ("I wrote one of the fastest DataFrame libraries") and DuckDB internals, adapted to a streaming CDC tool:

1. **Hardware sympathy.** Main memory is ~100–300 cycles away; L1 is ~1–3. Every structure is judged by cache behavior: contiguous columnar buffers, batches sized to be L2-resident, cache-line-padded queue indices, no pointer chasing on the hot path.
2. **The best performance gain is doing no work at all.** Pass bytes through undecoded whenever the sink accepts the source format (pgoutput `binary=true` cell → COPY BINARY datum is a length-prefixed pass-through). Skip unchanged TOAST columns. Prune columns at the source via publication column lists. No intermediate JSON, ever.
3. **Columnar batches are the only inter-stage currency.** Field names/types stored once per batch; values contiguous for SIMD; per-record dispatch amortized. Rows never cross a queue.
4. **Branchless kernels via separate validity bitmaps.** NULL lives in a bitmap, never as a sentinel. CDC adds a third state — *unchanged-TOAST* — which is a first-class second bitmap, not an afterthought (Postgres has both real `NaN` and `NULL`; conflating any of these is silent corruption).
5. **Contention-free parallelism.** Thread-owned state, SPSC rings, thread-local sink state merged at boundaries (DuckDB's Sink/Combine pattern). No shared mutable state, no locks on the data path.
6. **Interpreted, type-specialized execution — no JIT.** Per-column conversion plans (Postgres type → canonical vector → sink format) are resolved once per relation epoch into function-pointer tables; inner loops are tight enough for auto-vectorization + highway kernels. Fits a static binary; no LLVM.
7. **Ordering is the constraint that shapes parallelism.** The WAL is totally ordered; commit order must be preserved. Parallelism lives on orthogonal axes: the snapshot (embarrassingly parallel), per-sink encoders, uploads, and (opt-in) per-table apply.
8. **Bounded memory, explicit backpressure.** Fixed global budget, spill for the one truly stateful component (large in-flight transactions), and deliberate, loudly-metered slot lag as the pressure valve — never OOM, never unbounded queues.
9. **Correctness invariant above all:** *the destination is the sole authority on what it has durably applied.* The replication slot advances only to `min(sink durable LSNs)`; `confirmed_flush_lsn` is never trusted for dedup (slot state can rewind after a publisher crash — it persists only at checkpoints).
10. **Defaults are the product.** A 20-line config replicates a database. Every failure mode an operator will hit (slot bloat, schema drift, missing replica identity) has a designed state machine, a metric, and a remediation message — not a stack trace.

---

## 3. v1 scope

- **Source:** Postgres 13–17 (managed services included: RDS/Aurora/Cloud SQL/Azure). Logical replication via `pgoutput` only (in-core, binary, works everywhere; wal2json/test_decoding rejected).
- **Sinks:** Postgres (13+, MERGE fast path on 15+) and Snowflake (file mode + Snowpipe Streaming).
- **Modes:** initial parallel snapshot, continuous CDC, snapshot→CDC gapless handoff, per-table resync.
- **Non-goals for v1:** transforms (EL, not ETL), other sources, two-phase-commit decoding, distributed operation. One process per pipeline; scale-out later.

---

## 4. Architecture overview

Single process per pipeline. Static pipeline topology (an EL tool has no joins/sorts — no query planner, no event DAG needed):

```mermaid
flowchart LR
    PG[(Postgres\nwalsender)] -->|CopyBoth\nXLogData| T0[T0 Receiver\nI/O only]
    T0 -->|1 MiB arena blocks| T1[T1 Decode + Pivot\npgoutput parse, relation cache,\ntxn staging, row→columnar]
    T1 -->|sealed ColumnBatch\nrefcounted, immutable| R1{{SPSC rings}}
    R1 --> E1[PG sink encoder\nCOPY BINARY]
    R1 --> E2[Snowflake encoders ×2\nCSV+zstd / NDJSON]
    E1 --> C1[Committer\nstaging+MERGE+watermark txn]
    E2 --> U[Uploader pool ×4\ncurl-multi → stage/REST]
    U --> C2[Committer\nCOPY INTO / appendRows]
    C1 -->|durable LSN| FB[atomic flushed-LSN]
    C2 -->|durable LSN| FB
    FB -->|Standby Status Update\n10s timer on T0| PG
    TA[Admin thread\n:7644 /metrics /healthz\nslot poller 15s] -.-> PG
```

### Thread topology

| Thread | Role | Rationale |
|---|---|---|
| **T0 Receiver** | Owns the single, never-reconnected replication connection. Frame classification, keepalive replies, Standby Status Updates on an independent 10 s timer (immediately on `replyRequested`), reading an atomic flushed-LSN published by committers. Does **no parsing**. | Reconnecting re-reads WAL from `restart_lsn` — PeerDB measured minutes-to-hours of lag from routine reconnects. T0 never blocks on rings (backpressure = stop reading the socket), so keepalives always beat `wal_sender_timeout` (60 s default) even when a sink stalls. |
| **T1 Decode/Pivot** | Zero-copy pgoutput parse, relation cache + schema epochs, per-xid staging (with spill) for streamed transactions, row→columnar pivot into ColumnBatches. | Parse is memcpy-bound; the walsender is the ceiling, so fusing parse+pivot on one thread is free. A second decode thread stays a config option. |
| **T2..Tk Sink encoders** | Per-sink, thread-owned disjoint per-table state (no locks). Snowflake encoder pool default 2 — zstd at ~0.5–0.8 GB/s/core is the CPU bottleneck; scale by adding streams, never by multithreading one zstd context. | |
| **Committers** | One per sink connection: staging/MERGE/watermark transaction (PG) or COPY INTO/appendRows (Snowflake); publishes durable LSN. Single writer connection default = cross-table commit-order consistency. `parallel_apply=per_table` opt-in with a documented consistency downgrade. | |
| **Uploader pool** | 4 threads, curl-multi (network-bound). | |
| **Ta Admin** | HTTP listener, `pg_replication_slots` poller (15 s), schema-evolution barrier coordination. | |

Rings are rigtorp-style SPSC: cache-line-padded head/tail + cached opposing indices (5.5 M → 112 M items/s in Rigtorp's benchmark; padding is mandatory, not optional). Elements are **pointers to refcounted immutable batches**, never rows. Thread pinning and NUMA-local arenas ship together as one opt-in flag; single-socket default is unpinned (a huge page faulted on the wrong NUMA node is a net slowdown).

I/O: epoll/kqueue default; io_uring is a runtime-detected optional backend (Docker's default seccomp profile blocks it — it must never be the only path).

---

## 5. Data plane

### 5.1 Memory model

- **Receive arenas:** 1 MiB blocks, 64-byte aligned, with 64 bytes of readable tail padding (simdjson lesson: the fastest kernels over-read; unpadded buffers segfault intermittently on page boundaries). Intrusive refcounts; sealed batches pin the blocks their string cells point into; blocks recycle at refcount zero.
- **Global budget:** 70 % of the cgroup limit when one exists (dedicated container), else `min(1 GiB, 25 % host RAM)` (shared host). At 80 % of budget the receiver stops reading the socket. The pressure valve is deliberate, loudly-metered slot lag — never OOM.
- **Zero-copy discipline:** pgoutput cell payloads are `(ptr, len)` spans into the receive arena; the single copy happens at pivot time, fused with the big-endian byteswap (highway kernel). C++ has no borrow checker, so buffer lifetime is enforced by convention + tooling: const-only views after seal, ASan/TSan on every CI test, and a pgoutput parser fuzz target from day one. This is budgeted as first-class engineering, not a nice-to-have — zero-copy use-after-free is our top self-inflicted risk.

### 5.2 ColumnBatch

Arrow-compatible columnar batch, the universal currency:

- Per column: contiguous typed value buffer + **validity bitmap** + **unchanged-TOAST bitmap** (the third state is first-class: pgoutput sends `'u'` markers for unchanged out-of-line values, and naive appliers overwrite real data with NULLs — a known Debezium/Airbyte corruption trap).
- Variable-length values: 16-byte German-string cells (≤ 12 bytes inlined; else length + 4-byte prefix + pointer into arena), `kind ∈ {value, NULL, unchanged_toast} × {text, binary}`. Prefix enables comparisons without dereference.
- CDC metadata as **constant vectors** (DuckDB trick — one value for the whole batch where applicable): `_lb_op`, `_lb_commit_lsn`, `_lb_commit_ts`, `_lb_txn_seq` (a per-transaction sequence number: the total-order tiebreaker that makes downstream dedup order-insensitive).
- Header: `{relOid, schema_epoch, lsn_range, batch_id}`. Flat sealed batch — no internal 2048-row sub-vectors (DuckDB needs them for operators; an EL pipeline doesn't).
- Immutable after seal, refcounted → fan-out to multiple sinks is a pointer copy.

**Seal triggers** (every one of these is a flush path, and the timer path is designed and benchmarked as the *common* case — DuckDB can always wait to fill a vector; a CDC tool cannot):

```
4096 rows  |  8 MB  |  200 ms linger  |  source-txn boundary  |  schema-epoch change
```

4096 rows × ~2 KB rows ≈ 8 MB keeps the per-batch working set L2/L3-resident; interpreted-execution dispatch cost is amortized above ~1 k rows.

### 5.3 Large transactions

Negotiate pgoutput `streaming=on` (protocol v2, PG14+): large in-progress transactions stream in interleaved per-xid chunks instead of spilling on the publisher (and it turns O(N²) re-decoding of overlapping long transactions into O(N)). Client side: per-xid staging under a **shared budget** (default 40 % of global budget) with zstd-framed disk spill, cap 10 GiB. `Stream Abort` may abort a *sub*transaction — we discard exactly that subXid's buffered changes, nothing more. A single 100 M-row bulk UPDATE is the canonical OOM vector for CDC readers; this is the designed path for it.

---

## 6. Source: Postgres logical replication

### 6.1 Protocol

- libpq with `replication=database`; `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput` then `START_REPLICATION` (CopyBoth mode). libpq costs one buffer copy per CopyData frame but gives us auth/TLS/SCRAM for free; all parsing is done in place on the returned buffer. A hand-rolled wire client would save one memcpy against a 100–300 MB/s ceiling — deferred past v1 on principle ("do no work" includes engineering work that buys nothing).
- Negotiate the highest `proto_version` the server supports (PG13→1, PG14→2, PG15→3, PG16+→4), `binary 'true'`, `streaming 'on'`, `messages 'true'`; `TWO_PHASE` off in v1; `FAILOVER` on PG17+ so pipelines survive publisher failover without a re-snapshot.
- pgoutput is ideal for zero-copy: tag byte + fixed-width big-endian fields + NUL-terminated strings + length-prefixed cells. The parser is a single pass emitting `{tag, relOid, xid, spans[]}`. Only `Relation`/`Type` messages materialize (into the relation cache); everything else flows as spans.
- With `binary=true`, binary-capable types arrive in PG binary wire format (int/float big-endian, timestamps as µs-since-2000, numeric as base-10000 digit groups). For a Postgres sink these pass through to COPY BINARY **undecoded**. Text fallback decoders are kept permanently working (binary mode is strict: type mismatches that coerce fine in text hard-fail in binary; initial COPY stays text below PG16).

### 6.2 Relation cache and replica identity

`Relation` messages are the **only** DDL signal logical decoding provides (DDL statements are not replicated). Cache per relOid, diff on every arrival, bump `schema_epoch` on change, seal in-flight batches for that relation (§9).

REPLICA IDENTITY determines what UPDATE/DELETE carry: DEFAULT → PK columns ('K' tuple); FULL → whole old row ('O', and TOAST values are then present); NOTHING → UPDATE/DELETE **fail on the publisher**. That last one means adding a table to a publication can break the customer's production writes — `lightbytes check` validates RI *before* a table enters the publication, as a preflight, because the failure hits the source, not us.

### 6.3 Feedback and slot hygiene

- Standby Status Updates from T0's 10 s timer with `flushed = min(sink durable LSNs)` (atomic published by committers); immediately on `replyRequested`.
- **Idle advance:** when publications are quiet, advance flushed to the keepalive end-of-WAL LSN — otherwise the slot pins WAL generated by unrelated tables/databases (the classic RDS disk-full incident). Optional heartbeat (`pg_logical_emit_message` or a heartbeat table) for low-traffic databases.
- Slot monitoring is first-class: `restart_lsn` lag, `wal_status`, `safe_wal_size`, `invalidation_reason` polled every 15 s, exported as metrics with default alert thresholds. Slot invalidation (`max_slot_wal_keep_size` exceeded → `lost`) triggers the **re-snapshot state machine**, not an error message. TEMPORARY slots for dry runs; DROP on teardown. Slot-induced WAL bloat is the #1 CDC-tool-caused production outage; we own it end to end.

---

## 7. Initial snapshot

The snapshot is where PeerDB's 16× over Airbyte actually came from. Copy it wholesale:

1. `CREATE_REPLICATION_SLOT ... SNAPSHOT 'export'` — the creating connection then sits **idle** (the exported snapshot dies if it runs any command).
2. Partition every table into CTID ranges from a **relpages-derived block heuristic** (~500 k rows/partition; never `COUNT(*)` — PeerDB's original COUNT-based planner took 7+ hours on TB-scale tables; the block heuristic takes under a second). CTID ranges read heap pages in on-disk order: sequential I/O, no index needed, per-partition retry.
3. N workers (default 4 — primary-safe; throughput plateaus ~8 on source network anyway) each run `BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '...'; COPY (FORMAT binary) ...` — all perfectly consistent with `consistent_point`.
4. Per-partition completion recorded in local SQLite (non-authoritative scratch), mirrored to the destination — a killed 40-hour snapshot resumes at the partition level, not from zero (Airbyte's 83 h run first died at a 72 h timeout).
5. `START_REPLICATION` at `consistent_point`. Idempotent sinks absorb any boundary overlap. Nothing lost, nothing duplicated.

Postgres-target bulk path: COPY BINARY directly into final tables; docs recommend dropping indexes and raising `maintenance_work_mem`/`max_wal_size` for the load.

**Per-table resync** (also the recovery path for slot invalidation and incompatible type changes): build a shadow table via the snapshot machinery while CDC continues journaling, then atomically swap. No pipeline downtime.

---

## 8. Exactly-once semantics

At-least-once delivery + idempotent, watermark-guarded apply ≡ exactly-once. Per sink:

| Sink | Watermark mechanism |
|---|---|
| Postgres | `lightbytes.apply_progress(pipeline_id, last_applied_commit_lsn, last_batch_id)` updated **in the same transaction** as the data. Atomic by construction. |
| Snowflake (file) | **Deterministic filenames** `{table}_{first_lsn}_{last_lsn}_{seq}.csv.zst` — crash replay regenerates byte-identical names that COPY's 64-day load history refuses to load twice — plus `(_lb_lsn, _lb_txn_seq, _lb_batch_id)` on every journal row so the MERGE dedupes anything that slips through anyway. |
| Snowflake (streaming) | Channel offset token = `{commit_lsn:%016X}/{batch_seq}`; on restart, read the committed offset back from the channel and resume from that LSN. No local checkpoint store needed. |

On restart: resume from `min(sink watermarks)`; each sink drops events ≤ its own watermark. The slot is the low bound, never the dedup authority (§2, invariant 9).

---

## 9. Postgres sink

Per group-commit batch (≤ 50 k rows / 500 ms linger, whole source transactions only, single writer connection):

1. **Per-PK dedup, keep-last in `(commit_lsn, txn_seq)` order** — at sink-apply time, PG sink only (the Snowflake journal must receive *all* rows; its dedup happens in the MERGE). Mandatory: MERGE errors with "cannot affect row a second time" on duplicate keys.
2. **COPY BINARY** from column buffers (binary cells pass through undecoded) into persistent **UNLOGGED staging tables** (tool-private schema, `autovacuum off`, TRUNCATE per batch — persistent UNLOGGED beats temp tables, which churn catalogs at batch frequency; UNLOGGED is safe *only* for staging since data is replayable from the slot). COPY bypasses parser/planner and emits ~1.7× less WAL than INSERTs; TigerData measured binary COPY ≥ 3.6× the slowest method and "unbeatable" above ~10 k-row batches.
3. One **MERGE** per table (PG15+):
   - `WHEN MATCHED AND op='D' THEN DELETE`
   - `WHEN MATCHED THEN UPDATE SET col = CASE WHEN unchanged_mask THEN target.col ELSE staged.col END` ← TOAST protection: unchanged-TOAST cells never overwrite real data
   - `WHEN NOT MATCHED AND op<>'D' THEN INSERT`
   - PG13/14 fallback: `DELETE USING` + `INSERT ... ON CONFLICT DO UPDATE`.
4. `UPDATE lightbytes.apply_progress ...` → `COMMIT`, with `session_replication_role='replica'` (no trigger/FK firing, like native apply).

TRUNCATE + MERGE + watermark statements are pipelined (`PQpipelineSync`) across tables to hide RTT; COPY never runs inside pipeline mode (protocol restriction). Batches < 1 k rows skip staging entirely — pipelined prepared statements beat COPY setup below that. Group commit — many source transactions per target transaction — is the single biggest structural win over native logical replication apply (one commit per source txn, row-at-a-time) and over Debezium's JDBC sink (~2.3 k events/s).

MERGE lacks speculative insertion, so LightBytes is documented as the sole writer to target tables; a retry loop handles stray unique violations. No-PK tables: append-only/soft-delete mode, or RI FULL + PG16+ covering index with a documented lag-spiral warning (pre-PG16, RI FULL apply is a per-row sequential scan — lag grows the table, which grows the scan, which grows lag). Sequences aren't replicated (until PG19): `lightbytes cutover` runs `setval()`.

## 10. Snowflake sink

Pure REST — zero vendor libraries, no JVM: locally-signed RS256 JWT (OpenSSL) + HTTPS gives all three surfaces: SQL API v2 (COPY INTO, MERGE, DDL), S3/GCS multipart upload to a customer **external stage** (SQL API cannot PUT to internal stages — hard REST limitation), and the Snowpipe Streaming high-performance REST API (GA Sep 2025; the classic Java-only SDK is deprecated — never build on it). `libsnowflakeclient` is an optional vendored fallback for bucket-less users, off by default.

Both serverless paths now cost the same **0.0037 credits/GB (~$9–11/TB)**, so mode choice is purely latency vs simplicity:

- **File mode (default):** SIMD-escaped CSV + zstd (CSV.gz/zst is still Snowflake's fastest-ingesting format; re-benchmark vs Parquet once the vectorized scanner matures), 100–250 MB files for snapshot, ~32 MB for CDC batches, deterministic names (§8), `COPY INTO` an append-only journal `<table>__lb_journal` with `MATCH_BY_COLUMN_NAME` and **`ON_ERROR=ABORT_STATEMENT`** (silent row loss is corruption; `CONTINUE` is opt-in and its `rows_error_count` is a first-class alert). Snowflake outages spool to disk, costing disk instead of RAM.
- **Streaming mode (opt-in):** NDJSON ≤ 4 MB per appendRows, zstd Content-Encoding (saves bandwidth, not credits — billing is on uncompressed bytes), offset token = LSN/seq. Per-channel soft limits (1 MB/s observed, 10 RPS) are respected by PK-hash channel sharding past the limit (2 000 channels/pipe available). 5–10 s ingest-to-query latency.
- **`auto` mode (v1.0):** bulk catch-up via files → switch to streaming for the tail.

**Normalize:** scheduled MERGE from journal into final tables — default every 5 min, and this cadence is *the* user cost/freshness knob (in-warehouse MERGE frequency is the dominant Snowflake cost trap; unclustered large targets near-fully scan per merge). Dedup with `QUALIFY ROW_NUMBER() OVER (PARTITION BY pk ORDER BY _lb_lsn DESC, _lb_txn_seq DESC) = 1` (order-insensitive), CASE-on-unchanged-mask for TOAST, soft/hard delete per config, journal pruned after merge, clustering keys auto-recommended on merge PKs. Append-only/soft-delete mode is the cheapest option for users who just want the journal.

Typing happens in-flight in the engine — final typed tables land directly. No dbt second pass, no `_airbyte_raw` JSON blobs re-cast in the warehouse.

## 11. Schema evolution

Relation-message epoch diff → seal batches → drain pipeline to a barrier → apply DDL → resume. Per-table policy `auto | additive_only | pause`:

- **ADD COLUMN:** auto — PG sink: `ALTER TABLE` (incl. staging table); Snowflake: `ENABLE_SCHEMA_EVOLUTION=TRUE` + `MATCH_BY_COLUMN_NAME` (file), automatic schema evolution (streaming, Dec 2025+).
- **DROP COLUMN:** keep destination column, write NULLs, warn (dropping customer data automatically is not our call).
- **Rename / type change:** pause with a precise remediation command; `lightbytes resync --table` is the escape hatch (shadow-table swap, no pipeline downtime).

A paused table pins WAL — the alert says so explicitly: schema drift is a *source-side availability risk*, not just a sync failure. Row-filter publications (PG15) are handled by construction: filters transform UPDATEs into INSERT/DELETE, so the applier is an idempotent upsert that tolerates delete-of-absent.

## 12. Operational shell

```
lightbytes check      # 30+ preflights: wal_level, privileges, replica identities (missing RI
                      # breaks the SOURCE), publication coverage, max_slot_wal_keep_size advice,
                      # sink connectivity, JWT validity, type-map dry run
lightbytes snapshot   # parallel initial load, --resume at partition level
lightbytes run        # CDC (auto-runs snapshot first if needed)
lightbytes status     # lag, watermarks, slot health, per-table throughput
lightbytes doctor     # explains current alerts with remediation
lightbytes cutover    # sequence setval(), final consistency checks
```

One HTTP listener, default **:7644**: `/metrics` (Prometheus), `/healthz`, `/debug/slots`, `/debug/tables`. An error taxonomy (~10 classes: source-connectivity, slot, schema-drift, sink-capacity, data-quality, …) drives log structure, metric labels, and exit codes. Default alert thresholds ship in the docs with explanations. Config is one TOML file + env overrides:

```toml
[source.postgres]
dsn         = "postgres://replicator@prod-db:5432/app"
publication = "lightbytes_pub"
slot        = "lightbytes_main"

[sink.snowflake]
account   = "acme-prod"
user      = "LIGHTBYTES"
key_file  = "/etc/lightbytes/rsa_key.p8"
database  = "ANALYTICS"
schema    = "RAW"
stage     = "s3://acme-stage/lightbytes/"
mode      = "file"            # file | streaming
merge_interval = "5m"         # cost/freshness knob

[tables]
include = ["public.*"]
exclude = ["public.audit_log"]

[limits]
memory = "auto"               # 70% cgroup | min(1GiB, 25% RAM)
```

## 13. Technology stack

| Concern | Choice | Why |
|---|---|---|
| Language / build | C++23, CMake, static musl builds (x86_64 + aarch64) + macOS dev | single binary, instant startup |
| SIMD | google/highway (`HWY_DYNAMIC_DISPATCH`) | one vector-length-agnostic codebase → SSE2…AVX-512, NEON, SVE, RVV; production-proven (Chromium, JPEG XL, NumPy) |
| UTF-8 validation | simdutf | ~13 GB/s validation, < 1 instruction/byte |
| Float/int parse | fast_float + SWAR int parser | ~1 GB/s floats (Eisel–Lemire); multiple GB/s ints |
| JSON (jsonb cells, config) | simdjson / toml++ | JSON is a payload type, never the transport |
| Hash / checksum | xxHash (XXH3), hardware CRC32C | 30 GB/s bulk hash; PG WAL is CRC-32C (Castagnoli — the zlib polynomial is wrong *and* slow) |
| Compression | zstd (level 1–3), libdeflate | zstd-1 ≈ 0.5–0.8 GB/s/core — the pipeline's CPU bottleneck, hence encoder pools |
| Postgres | libpq (CopyBoth, pipeline mode) | auth/TLS/SCRAM for free; parse in place |
| Snowflake | libcurl + OpenSSL (JWT RS256) | pure REST, no JVM |
| Hash tables | SIMD-probing Swiss table (absl or equivalent) | dictionary encoding & dedup are hash-bound, not hash-function-bound |
| Queues | rigtorp-style SPSC rings | 112 M+ items/s with padding; batches as elements |
| Scratch state | SQLite (non-authoritative only) | snapshot partition ledger; watermarks live in destinations |
| CI | ASan/TSan/UBSan on every test; pgoutput fuzzing; PG13–17 container matrix; differential type round-trip suite | the zero-copy tax, paid explicitly |

### Per-core pipeline budget (from measured library throughputs)

| Stage | Throughput/core |
|---|---|
| pgoutput binary decode | memcpy-bound, multi-GB/s (byteswap fused into pivot copy) |
| text→typed (snapshot text fallback) | ~1 GB/s floats; numerics/timestamps slower — why we prefer FORMAT binary |
| row→columnar pivot | memory-bandwidth-bound (~10–30 GB/s shared) |
| CRC32C / XXH3 | 20–30 GB/s (noise) |
| **zstd-1 encode** | **0.5–0.8 GB/s ← bottleneck, scaled by pool** |
| TLS (AES-NI) | 5–10 GB/s |

End-to-end ≈ 0.5–1 GB/s per core ⇒ ~2 cores absorb a saturated walsender. Hot-cache microbenchmarks overstate reality (all stages share DRAM bandwidth); the budget already discounts for that.

## 14. Roadmap

Sequencing principle: **Postgres-sink-first, correctness gates as exit criteria, reliability harness before breadth.**

| Milestone | Content | Exit criteria |
|---|---|---|
| **M0** (wk 0–2) | Repo, static builds, vendored deps, config, error taxonomy, metrics skeleton, sanitizer CI, pgoutput fuzz scaffold, live-PG differential rig (PG13–17) | `lightbytes check` runs core preflights against live PG |
| **v0.1** (wk 2–8) | Pg→Pg CDC core: receiver + feedback, pgoutput parser (text, non-streamed), ColumnBatch + pivot, UNLOGGED staging + MERGE + watermark, per-PK dedup, trickle mode | **kill -9 chaos suite at every pipeline stage: zero loss, zero dupes across 10 k restarts**; TOAST-unchanged never overwrites |
| **v0.2** (wk 8–14) | Parallel CTID snapshot + resume; `binary=true` + COPY BINARY (gated on per-type differential round-trip suite); streamed transactions + spill; group commit; pipeline mode | 1 TB Pg→Pg ≥ 123 MB/s; partition-level resume after kill; ≥ 200 k rows/s MERGE apply on 8 vCPU; < 2 GB RSS |
| **v0.3** (wk 14–20) | Snowflake file mode: JWT + SQL API + SigV4 multipart, SIMD CSV+zstd, deterministic names, journal + QUALIFY-MERGE, disk spool | crash-replay yields zero journal dupes; 1.5 TB snapshot reproduction; dual-sink min-watermark verified |
| **v0.4** (wk 20–26) | Schema evolution barrier, pause policies, shadow-swap resync, full `check`/`status`/`doctor`, heartbeat, slot-invalidation state machine, alerts | DDL storm soak test, zero silent corruption; lost slot recovers hands-free |
| **v0.5** (wk 26–32) | Snowpipe Streaming + channel sharding, `mode=auto`, opt-in per-table parallel apply, encoder pool scaling, io_uring backend, optional Parquet | sub-minute lag at 5 k TPS; channel crash-recovery via offset fetch |
| **v1.0** (wk 32–40) | Managed-PG matrix (RDS/Aurora/CloudSQL/Azure), PG17 failover slots, no-PK modes, NUMA opt-in, CI-gated published benchmarks | benchmarks published as reproductions: per-core MB/s + RAM footprint vs Airbyte/Debezium/PeerDB setups |

Deliberately deferred past v1: hand-rolled wire protocol, PK-hash sub-partitioned parallel apply, bounded last-image TOAST cache, two-phase decoding, per-sink independent slots, Parquet-by-default.

## 15. Top risks (owned, not resolved)

1. **Zero-copy use-after-free** — C++ has no borrow checker. Mitigation: pin protocol, const-after-seal, sanitizers + fuzzing in CI as first-class budget.
2. **Backpressure endgame** — beyond the spill cap, pressure becomes WAL retention on the *customer's* primary. No free lunch; mitigation is monitoring both ends loudly and documented `max_slot_wal_keep_size` guidance.
3. **Schema-drift pause pins WAL** — a paused table is a source-side availability risk; alerts say so and `resync --table` bounds the blast radius.
4. **Snowpipe Streaming high-performance API youth** (GA Sep 2025) — file mode is the default precisely so streaming can mature as opt-in.
5. **Scope vs small team** — mitigated by Postgres-sink-first sequencing; Snowflake ships one milestone later on the same batch/watermark machinery.

## 16. Key references

- Polars design principles: https://pola.rs/posts/i-wrote-one-of-the-fastest-dataframe-libraries/
- DuckDB internals: https://www.greybeam.ai/blog/duckdb-internals-part-1 · https://duckdb.org/docs/current/internals/vector.html · Leis et al., *Morsel-Driven Parallelism* (2014)
- Postgres protocol: https://www.postgresql.org/docs/current/protocol-logical-replication.html · protocol-logicalrep-message-formats.html
- PeerDB: https://blog.peerdb.io/parallelized-initial-load-for-cdc-based-streaming-from-postgres · benchmarking-postgres-replication-peerdb-vs-airbyte
- Airbyte's own rework: https://airbyte.com/blog/speed-improvements
- Supermetal CDC benchmark: https://www.supermetal.io/blog/cdc-benchmark-supermetal-debezium-flink
- Snowflake: snowpipe-streaming-high-performance REST docs · data-load-snowpipe-billing (0.0037 credits/GB model, Dec 2025)
- Postgres bulk ingest: https://www.tigerdata.com/blog/benchmarking-postgresql-batch-ingest
- SIMD: github.com/google/highway · simdjson.org · lemire.me (UTF-8, number parsing, integer decoding) · rigtorp.se/ringbuffer
