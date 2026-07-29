# LightBytes — Design Document (v1)

**A single-binary, C++ data-movement engine. Postgres WAL CDC + parallel snapshot → Postgres and Snowflake. Built to be 10–100× lighter than Airbyte/Fivetran and as fast as the source allows.**

**North star: be to data movement what DuckDB is to analytics.** DuckDB proved that one process on one machine, engineered with hardware sympathy, covers the overwhelming majority of real analytics workloads — no cluster, no services, larger-than-memory by design. LightBytes applies the same thesis to replication: one small static binary (target < 50 MB) that moves TB-scale datasets and unbounded change streams on a single machine, in bounded memory, with graceful out-of-core spill at every stateful point, and true streaming semantics — incremental, watermarked progress over an unbounded totally-ordered input, never load-everything-then-write.

> Status: Postgres→Postgres is implemented and verified on PG13–17 (see §14 for per-milestone status). MySQL→Postgres is implemented and rig-verified on MySQL 8.0; the S3, ClickHouse and Iceberg sinks are rig-verified. The Snowflake sink is built but has never run against a live account. Revised after a 4-lens performance audit (see [docs/qa/Q&A-2026-07-24.md](docs/qa/Q&A-2026-07-24.md)): the catch-up/drain regime is now a first-class design regime alongside steady state, and two Snowflake economics errors are corrected.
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
8. **Larger-than-memory by design, explicit backpressure.** A fixed global budget with graceful disk spill at *every* stateful point — in-flight transaction staging, the sealed-batch queues of every sink, and the Snowflake upload spool — so dataset size, transaction size, and sink outages are bounded by disk, not RAM (DuckDB's out-of-core discipline applied to a stream). Backpressure beyond spill is deliberate, loudly-metered slot lag — never OOM, never unbounded queues.
9. **Correctness invariant above all:** *the destination is the sole authority on what it has durably applied.* The replication slot advances only to `min(sink durable LSNs)`; `confirmed_flush_lsn` is never trusted for dedup (slot state can rewind after a publisher crash — it persists only at checkpoints).
10. **Defaults are the product.** A 20-line config replicates a database. Every failure mode an operator will hit (slot bloat, schema drift, missing replica identity) has a designed state machine, a metric, and a remediation message — not a stack trace.
11. **Two regimes, one pipeline: tail and drain.** Steady state (tail) wants small batches and low latency; catch-up after downtime (drain) replays WAL at disk speed and wants everything big. Every sizing decision — seals, group commits, file sizes, thread counts, merge cadence — is a *function of observed slot lag*, not a constant. Static sizing tuned for the tail becomes the ceiling during drain, which is exactly when speed decides how much WAL piles up on the customer's primary.

---

## 3. v1 scope

- **Source:** Postgres 13–17 (managed services included: RDS/Aurora/Cloud SQL/Azure). Logical replication via `pgoutput` only (in-core, binary, works everywhere; wal2json/test_decoding rejected).
- **Sinks:** Postgres (13+, MERGE fast path on 15+) and Snowflake (file mode + Snowpipe Streaming).
- **Modes:** initial parallel snapshot, continuous CDC, snapshot→CDC gapless handoff, per-table resync.
- **Non-goals by conviction (not just for v1):** transforms (EL, not ETL) and distributed operation — single-machine is the design point, exactly as with DuckDB; one process owns one pipeline, and fleets scale horizontally by running many. Non-goals for v1 specifically: two-phase-commit decoding.
- **Connector breadth is now in scope** (decided 2026-07-27, superseding "other sources" as a v1 non-goal): sources MySQL and SQL Server, sinks S3, ClickHouse, BigQuery and Databricks. See §14 for sequencing and for why Oracle is deferred.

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
    U --> C2[Committer\ninsertFiles / COPY INTO / appendRows]
    C1 -->|durable LSN| FB[atomic flushed-LSN]
    C2 -->|durable LSN| FB
    FB -->|Standby Status Update\n10s timer on T0| PG
    TA[Admin thread\n:7644 /metrics /healthz\nslot poller 15s] -.-> PG
```

### Thread topology

| Thread | Role | Rationale |
|---|---|---|
| **T0 Receiver** | Owns the single, never-reconnected replication connection. Frame classification, keepalive replies, Standby Status Updates on an independent 10 s timer (immediately on `replyRequested`), reading an atomic flushed-LSN published by committers. Does **no parsing**. | Reconnecting re-reads WAL from `restart_lsn` — PeerDB measured minutes-to-hours of lag from routine reconnects. T0 never blocks on rings (backpressure = stop reading the socket), so keepalives always beat `wal_sender_timeout` (60 s default) even when a sink stalls. |
| **T1 Decode/Pivot** | Zero-copy pgoutput parse, relation cache + schema epochs, per-xid staging (with spill) for streamed transactions, row→columnar pivot into ColumnBatches. | Parse is memcpy-bound; at the steady-state walsender ceiling, fusing parse+pivot on one thread is free. During drain, the controller auto-engages a second decode thread (parse/pivot split over an SPSC ring) — a static config flag would never be set before the outage that needs it. |
| **T2..Tk Sink encoders** | Per-sink, thread-owned disjoint per-table state (no locks). Snowflake encoder pool default 2 — zstd at ~0.5–0.8 GB/s/core is the CPU bottleneck; scale by adding streams, never by multithreading one zstd context. | Pool auto-scales under drain (controller), bounded by the core budget — 2 encoders cap at ~1–1.6 GB/s, fine for the tail, a ceiling during backlog drain. |
| **Committers** | One per sink connection: staging/MERGE/watermark transaction (PG) or COPY INTO/appendRows (Snowflake); publishes durable LSN. Single writer connection default = cross-table commit-order consistency. `parallel_apply=per_table` opt-in with a documented consistency downgrade. | |
| **Uploader pool** | 4 threads, curl-multi (network-bound). | |
| **Ta Admin** | HTTP listener, `pg_replication_slots` poller (15 s), schema-evolution barrier coordination. | |

Rings are rigtorp-style SPSC: cache-line-padded head/tail + cached opposing indices (5.5 M → 112 M items/s in Rigtorp's benchmark; padding is mandatory, not optional). Elements are **pointers to refcounted immutable batches**, never rows. Thread pinning and NUMA-local arenas ship together as one opt-in flag; single-socket default is unpinned (a huge page faulted on the wrong NUMA node is a net slowdown).

I/O: epoll/kqueue default; io_uring is a runtime-detected optional backend (Docker's default seccomp profile blocks it — it must never be the only path).

### The drain controller

One small feedback loop implements principle 11 (the performance audit traced eight separate findings to the same root: static sizing in a two-regime system). Its inputs already exist — slot lag (15 s poller), ring occupancy, sink commit latency. When lag exceeds a threshold it scales the pipeline toward throughput; as lag approaches zero it decays back to latency settings:

| Knob | Tail (steady state) | Drain (catch-up) |
|---|---|---|
| Batch seal | 4096 rows / 8 MB / 200 ms | up to 64–128 MB, linger off |
| PG group commit | 50 k rows / 500 ms | up to 250 k–1 M rows (budget-bounded) — per-PK dedup collapses hot-key backlogs superlinearly with window size |
| Snowflake CDC files | ~32 MB | grow toward 100–250 MB (the COPY/load-parallelism sweet spot) |
| Decode threads | 1 (fused) | 2 (parse/pivot split) |
| Encoder pool | 2 | up to core budget |
| Normalize MERGE | every `merge_interval` | deferred until near-tail, then one MERGE |
| Memory budget | configured default | may borrow up to a configured drain ceiling |

Latency during drain is already lost by definition; the controller trades it for exactly what drain needs — fewer fixed costs per byte and bigger dedup windows. Guardrails: monotonic knob maps with hysteresis, every active value exported as a metric, and `--static-sizing` pins tail values for operators who want determinism.

---

## 5. Data plane

### 5.1 Memory model

- **Receive arenas:** 1 MiB blocks, 64-byte aligned, with 64 bytes of readable tail padding (simdjson lesson: the fastest kernels over-read; unpadded buffers segfault intermittently on page boundaries). Intrusive refcounts; sealed batches pin the blocks their string cells point into; blocks recycle at refcount zero.
- **Global budget:** 70 % of the cgroup limit when one exists (dedicated container), else `min(4 GiB, 25 % host RAM)` (shared host — the audit showed a 1 GiB cap gave single-digit *seconds* of burst absorption on large hosts while 25 % was already the real guardrail). At 80 % of budget, sealed batches overflow to disk spool; only at the spool cap does the receiver stop reading the socket. The pressure-valve order is deliberate: RAM → local disk → loudly-metered slot lag — never OOM.
- **Sealed-batch spool, all sinks:** one bounded spool mechanism serves in-flight transaction staging, Snowflake outages, *and the ordinary sealed-batch queues of every sink* — batches are immutable and refcounted, so serializing them is mechanical. A slow Postgres target costs local disk, not customer-primary WAL (the v0 draft gave Snowflake a spool but not the PG path — an asymmetry with no rationale). This is what makes larger-than-memory a property of the whole pipeline, not just of big transactions.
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

4096 rows × ~2 KB rows ≈ 8 MB keeps the per-batch working set L2/L3-resident; interpreted-execution dispatch cost is amortized above ~1 k rows. These are *tail* values — the drain controller (§4) scales them up during catch-up. For many-table schemas (hundreds of quiet tables emitting 5-row timer batches would pay ~200× worse amortization), cold tables coalesce into shared multi-relation trickle batches with an adaptive linger (up to 1–2 s, bounded by the lag SLO); hot tables keep 200 ms.

### 5.3 Large transactions

Negotiate pgoutput `streaming=on` (protocol v2, PG14+): large in-progress transactions stream in interleaved per-xid chunks instead of spilling on the publisher (and it turns O(N²) re-decoding of overlapping long transactions into O(N)). Client side: per-xid staging under a **shared budget** (default 40 % of global budget) with disk spill, cap 10 GiB. Spill frames are lz4 (or raw), written by a dedicated low-priority spill thread fed over an SPSC ring — never zstd on the decode thread: spill is written once and read once, sequentially, on local disk, and burning the decode core to compress it during the exact burst that causes spilling would halve decode throughput at the worst possible moment. `Stream Abort` may abort a *sub*transaction — we discard exactly that subXid's buffered changes, nothing more. A single 100 M-row bulk UPDATE is the canonical OOM vector for CDC readers; this is the designed path for it.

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
- **Idle advance:** when publications are quiet, advance flushed to the keepalive end-of-WAL LSN — otherwise the slot pins WAL generated by unrelated tables/databases (the classic RDS disk-full incident). Only legal with nothing in flight: no sealed batch pending *and* no rows still held in the pivot, because a flush position covering rows that are only in memory lets the slot advance past them. The same position is persisted as the destination watermark, so a quiet period cannot leave the recorded watermark behind the slot — otherwise `status` lag drifts and restart depends on `START_REPLICATION` clamping up to `confirmed_flush`, which §8 deliberately does not trust.
- **Heartbeat** (`[heartbeat] interval`, default 30 s, `0` disables): a transactional `pg_logical_emit_message` on a second source connection, so a quiet publication still produces something the decoder must forward. Transactional matters — pgoutput only forwards the message itself from PG14 (`messages` option); before that the commit around it is what reaches the client. The function returns the LSN it wrote, so the round trip is observable on every version: the heartbeat has completed once the stream reports it is past that LSN. It also keeps the background writer logging `RUNNING_XACTS`, which is what `restart_lsn` actually advances on. Availability aid, never a correctness mechanism: it degrades (standby source, missing EXECUTE, repeated failures) and never stops replication.
- Slot monitoring is first-class: `restart_lsn` lag, `wal_status`, `safe_wal_size` and the invalidation reason, exported as metrics with default alert thresholds. (That last column moved — `invalidation_reason` is PG17, PG16 has `conflicting`, PG13–15 have neither — and asking the wrong server for it errors rather than degrading, so one shared expression builds it.) Slot invalidation (`max_slot_wal_keep_size` exceeded → `lost`) triggers the **re-snapshot state machine**, not an error message: `run` detects it at startup and, under `[recovery] on_slot_invalidation = "resnapshot"` (the default), drops the dead slot, creates a replacement — pinning WAL from that point — resyncs every published table into it, and only then moves the watermark. The watermark moving last is what makes a crash mid-recovery safe: the old unreachable watermark next to a healthy new slot still reads as invalidated, so the next start resumes recovery rather than streaming onto half-rebuilt tables. `"fail"` stops with the remediation instead. Detection is deliberately narrow — a vanished slot, `wal_status = 'lost'`, a reported invalidation, or a slot whose `confirmed_flush` is somehow *ahead* of the destination (something else moved it, and resuming would clamp over the gap). `extended` and `unreserved` are alerts, not invalidations. TEMPORARY slots for dry runs; DROP on teardown. Slot-induced WAL bloat is the #1 CDC-tool-caused production outage; we own it end to end.

---

## 7. Initial snapshot

The snapshot is where PeerDB's 16× over Airbyte actually came from. Copy it wholesale:

1. `CREATE_REPLICATION_SLOT ... SNAPSHOT 'export'` — the creating connection then sits **idle** (the exported snapshot dies if it runs any command).
2. Partition every table into CTID ranges from a **relpages-derived block heuristic** (~500 k rows/partition; never `COUNT(*)` — PeerDB's original COUNT-based planner took 7+ hours on TB-scale tables; the block heuristic takes under a second). CTID ranges read heap pages in on-disk order: sequential I/O, no index needed, per-partition retry.
3. N workers each run `BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '...'; COPY (FORMAT binary) ...` — all perfectly consistent with `consistent_point`. **Default 8 workers** (the measured plateau — a default of 4 was leaving ~2× wall-clock on the table) reached by an adaptive ramp: start at 4, watch per-worker COPY throughput and source load signals, climb while marginal MB/s still rises; auto-raise the ceiling (16–48) when the source is a read replica.
4. Per-partition completion recorded in local SQLite (non-authoritative scratch), mirrored to the destination — a killed 40-hour snapshot resumes at the partition level, not from zero (Airbyte's 83 h run first died at a 72 h timeout).
5. **CDC starts concurrently with the snapshot, not after it:** `START_REPLICATION` at `consistent_point` begins as soon as the workers have pinned their transactions, journaling changes while the parallel COPY runs (coarse-grained DBLog-style interleaving — the idempotent MERGE/QUALIFY machinery already resolves snapshot-vs-CDC overlap per key). This bounds slot WAL retention to near zero instead of snapshot-duration: a 12 h snapshot on a busy source would otherwise pin 0.4–2 TB of WAL on the primary and then drain it through the single-threaded walsender for hours more. Nothing lost, nothing duplicated.

Postgres-target bulk path: COPY BINARY directly into final tables with **automated index management** (default-on for tool-created targets, opt-in for pre-existing ones): capture index/constraint DDL into the resume ledger, drop secondary indexes, COPY, rebuild in parallel with boosted `maintenance_work_mem`. Indexes are the dominant target-side slowdown (2–5× on multi-index tables), and guidance the median user won't follow is not a mechanism. Session-level tuning is applied automatically where permissions allow and surfaced by `check` otherwise.

**Per-table resync** (`resync --table`, also the recovery path for slot invalidation and incompatible type changes): build a shadow table via the snapshot machinery while CDC continues journaling, then atomically swap. No pipeline downtime.

The swap is where the correctness lives, and it is not "rename when the copy finishes". A swap is only safe while the shadow is at least as current as the live pipeline: changes the pipeline has already applied to the old table are never re-delivered, and there is no way to ask for them again — `START_REPLICATION` clamps `start_lsn` up to `confirmed_flush`. So the shadow is built at its own slot's consistent point (which also pins the WAL the catch-up needs), caught up from that slot applying **only** that one relation, and then swapped under two locks taken in this order: `ACCESS EXCLUSIVE` on the live table, then `SELECT ... FOR UPDATE` on the live pipeline's progress row. The second cannot advance without committing data through the first, so the live watermark holds still while the comparison and the renames happen; if the shadow is still behind, the transaction rolls back and another catch-up round runs. Taking the row first instead deadlocks against an apply already in flight.

The table being replaced is renamed aside and **kept** (invariant 6: we do not destroy user data on our own initiative); `--drop-replaced` opts into removing it.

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

Per group-commit batch (tail: ≤ 50 k rows / 500 ms linger; drain: controller-scaled toward 1 M rows — whole source transactions only, single writer connection):

1. **Per-PK dedup, keep-last in `(commit_lsn, txn_seq)` order** — at sink-apply time, PG sink only (the Snowflake journal must receive *all* rows; its dedup happens in the MERGE). Mandatory: MERGE errors with "cannot affect row a second time" on duplicate keys.
2. **PK-sort the deduped batch** (highway `vqsort` on the key column — the German-string 4-byte prefix exists for exactly this compare-without-dereference pattern). The MERGE then probes the target btree in ascending key order — each leaf page touched once, sequential readahead effective — instead of up to 50 k random probes into a cold index. One in-cache pass over keys the dedup hash already touched; benefits every batch, biggest effect under drain.
3. **COPY BINARY** from column buffers (binary cells pass through undecoded) into persistent **UNLOGGED staging tables** (tool-private schema, `autovacuum off`, TRUNCATE per batch — persistent UNLOGGED beats temp tables, which churn catalogs at batch frequency; UNLOGGED is safe *only* for staging since data is replayable from the slot). COPY bypasses parser/planner and emits ~1.7× less WAL than INSERTs; TigerData measured binary COPY ≥ 3.6× the slowest method and "unbeatable" above ~10 k-row batches.
4. One **MERGE** per table (PG15+):
   - `WHEN MATCHED AND op='D' THEN DELETE`
   - `WHEN MATCHED THEN UPDATE SET col = CASE WHEN unchanged_mask THEN target.col ELSE staged.col END` ← TOAST protection: unchanged-TOAST cells never overwrite real data
   - `WHEN NOT MATCHED AND op<>'D' THEN INSERT`
   - PG13/14 fallback: `DELETE USING` + `INSERT ... ON CONFLICT DO UPDATE`.
5. `UPDATE lightbytes.apply_progress ...` → `COMMIT`, with `session_replication_role='replica'` (no trigger/FK firing, like native apply).

TRUNCATE + MERGE + watermark statements are pipelined (`PQpipelineSync`) across tables to hide RTT; COPY never runs inside pipeline mode (protocol restriction). Batches < 1 k rows skip staging entirely — pipelined prepared statements beat COPY setup below that. Group commit — many source transactions per target transaction — is the single biggest structural win over native logical replication apply (one commit per source txn, row-at-a-time) and over Debezium's JDBC sink (~2.3 k events/s).

MERGE lacks speculative insertion, so LightBytes is documented as the sole writer to target tables; a retry loop handles stray unique violations. No-PK tables: append-only/soft-delete mode, or RI FULL + PG16+ covering index with a documented lag-spiral warning (pre-PG16, RI FULL apply is a per-row sequential scan — lag grows the table, which grows the scan, which grows lag). Sequences aren't replicated (until PG19): `lightbytes cutover` runs `setval()`.

**Drain-mode parallel apply:** when slot lag exceeds threshold, a hot table's deduped, PK-sorted staged rows shard across N connections by PK-hash range — safe precisely because per-PK dedup already collapsed the window to one row per key, making rows order-independent within the batch; per-shard watermarks track progress, and the pipeline reverts to single-writer commit-order mode as lag clears. (During drain the destination is inconsistent-by-construction anyway; the cross-table consistency argument binds only at the tail.) Steady-state PK-hash parallel apply stays deferred.

**Wire-format heuristic per relation:** binary passthrough is not always the cheapest wire — a binary int8 costs 12 bytes vs 1–2 text chars, a 6–12× inflation on narrow integer tables, paid on both hops, with no libpq wire compression available. The per-relation conversion plan picks text COPY for int/bool-dominant schemas (text decoders are kept permanently working anyway) and binary for timestamp/numeric/float/bytea-heavy ones; WAN deployments get a documented zstd-tunnel recipe and link-utilization metrics so operators can see when the wire is the ceiling.

## 10. Snowflake sink

Pure REST — zero vendor libraries, no JVM: locally-signed RS256 JWT (OpenSSL) + HTTPS gives all three surfaces: SQL API v2 (COPY INTO, MERGE, DDL), S3/GCS multipart upload to a customer **external stage** (SQL API cannot PUT to internal stages — hard REST limitation), and the Snowpipe Streaming high-performance REST API (GA Sep 2025; the classic Java-only SDK is deprecated — never build on it). `libsnowflakeclient` is an optional vendored fallback for bucket-less users, off by default.

**Billing reality (audit-corrected — the v0 draft contained two economics errors):** (1) `COPY INTO` via SQL API executes on a customer **warehouse** — 60 s minimum billing per resume; a continuously-loading XS ≈ $60–70/day. The serverless 0.0037 credits/GB (~$9–11/TB) file path is classic **Snowpipe `insertFiles` REST**. (2) Text formats are billed on **uncompressed** bytes, binary formats at observed size — and CSV first *inflates* binary data ~1.5–2× into ASCII, so CSV carries a 4–8× serverless-ingest-billing penalty vs Parquet (~$90–110 vs ~$15–25 per 10 TB/month, forever). Format and load path are therefore chosen per phase:

- **CDC file mode (default): Parquet + zstd → serverless Snowpipe `insertFiles`.** Columnar batches encode natively to Parquet (highway bit-pack/dictionary kernels; no Arrow, no JVM) — binary-billed, never re-parsed from text, and the one sink format where our columnar layout is native. ~32 MB files at the tail, grown toward 100–250 MB under drain by the controller. Deterministic names (§8) still guard replays: Snowpipe dedupes file names for 14 days, and the `(_lb_lsn, _lb_txn_seq, _lb_batch_id)` MERGE guard covers anything older. Lands in the append-only journal `<table>__lb_journal`; **no warehouse in the CDC load path at all**. Parquet's type mapping is gated on the same differential round-trip suite as binary COPY; SIMD-escaped CSV stays as the permanently-working fallback.
- **Snapshot bulk mode: CSV.gz/zst → `COPY INTO` on a user-sized warehouse.** For the one-off bulk load the warehouse is running anyway and CSV is Snowflake's fastest-ingesting COPY format (15–28 TB/hr class) — wall-clock beats per-GB billing here. `MATCH_BY_COLUMN_NAME`, **`ON_ERROR=ABORT_STATEMENT`** (silent row loss is corruption; `CONTINUE` is opt-in and its `rows_error_count` is a first-class alert).
- **Streaming mode (opt-in):** NDJSON ≤ 4 MB per appendRows, zstd Content-Encoding (saves bandwidth, not credits — billing is on uncompressed bytes), offset token = LSN/seq. Per-channel soft limits (1 MB/s observed, 10 RPS) are respected by PK-hash channel sharding past the limit (2 000 channels/pipe available). 5–10 s ingest-to-query latency.
- **`auto` mode (ships together with streaming, v0.5):** bulk catch-up via files → streaming for the tail; files are also the automatic fallback whenever backlog exceeds what per-channel limits can drain.

Snowflake outages spool to disk, costing disk instead of RAM.

**Normalize:** scheduled MERGE from journal into final tables — default every 5 min, and this cadence is *the* user cost/freshness knob (in-warehouse MERGE frequency is the dominant Snowflake cost trap; unclustered large targets near-fully scan per merge). Dedup with `QUALIFY ROW_NUMBER() OVER (PARTITION BY pk ORDER BY _lb_lsn DESC, _lb_txn_seq DESC) = 1` (order-insensitive), CASE-on-unchanged-mask for TOAST, soft/hard delete per config, journal pruned after merge. Clustering keys on merge PKs are a size-thresholded opt-out (`cluster_targets_over`, default 100 GB; `doctor` explains the reclustering cost trade-off) — "recommended" clustering that the user must notice is a full-scan tax paid indefinitely. The schedule is **backlog-aware** (`normalize_during_backlog = defer`, default): during drain, merging rows that are superseded minutes later burns 10–24× the compute of one end-of-catch-up MERGE and buys zero freshness, so normalize waits until the journal is near-tail, runs once, then resumes the interval. Append-only/soft-delete mode is the cheapest option for users who just want the journal. Dynamic Tables (Snowflake-managed incremental refresh) are the candidate alternative normalize executor for a later version — same journal, different executor.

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
lightbytes setup-source  # create/reconcile the publication incl. column lists & row
                      # filters (PG15+) from [tables] config — source-side pruning is
                      # a mechanism, not documentation advice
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

# projection pushdown: don't ship bytes through the walsender — the one
# resource that cannot scale — or onto the Snowflake ingest bill
[tables.columns]
"public.users" = { exclude = ["password_hash", "raw_payload"] }

[limits]
memory = "auto"               # 70% cgroup | min(4GiB, 25% RAM); drain may borrow to a ceiling
```

## 13. Technology stack

| Concern | Choice | Why |
|---|---|---|
| Language / build | C++23, CMake, static musl builds (x86_64 + aarch64) + macOS dev | single binary, instant startup. **Shipped: 6.0 MB fully static, against the < 50 MB target** — nothing vendored, since every dependency has a static archive on Alpine; CI runs rigs against the static artifact rather than a dynamic stand-in |
| SIMD | google/highway (`HWY_DYNAMIC_DISPATCH`) | one vector-length-agnostic codebase → SSE2…AVX-512, NEON, SVE, RVV; production-proven (Chromium, JPEG XL, NumPy) |
| UTF-8 validation | simdutf | ~13 GB/s validation, < 1 instruction/byte |
| Float/int parse | fast_float + SWAR int parser | ~1 GB/s floats (Eisel–Lemire); multiple GB/s ints |
| JSON (jsonb cells, config) | simdjson / toml++ | JSON is a payload type, never the transport |
| Hash / checksum | xxHash (XXH3), hardware CRC32C | 30 GB/s bulk hash; PG WAL is CRC-32C (Castagnoli — the zlib polynomial is wrong *and* slow) |
| Compression | zstd (level 1–3), libdeflate, lz4 (spill) | zstd-1 ≈ 0.5–0.8 GB/s/core — the pipeline's CPU bottleneck, hence encoder pools |
| Parquet encode | minimal in-house writer + highway bit-pack/dictionary kernels | CDC journal files: binary-billed (4–8× cheaper serverless ingest), never re-parsed from text; no Arrow/JVM dependency |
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

| Milestone | Status | Content |
|---|---|---|
| **M0** | ✅ shipped | CMake C++23 project, vendored toml++, ASan/TSan/UBSan presets, libFuzzer target, error taxonomy with stable exit codes, config loader, metrics registry, `check` with 11 live preflights, PG13–17 CI matrix |
| **v0.1** | ✅ shipped | Zero-copy pgoutput parser, relation cache with schema epochs, ColumnBatch with three-state cells, pivot with the no-partial-transaction contract, CopyBoth receiver with keepalive/feedback, PG sink (dedup → PK-sort → COPY → MERGE/fallback → watermark, all in one transaction), `run`. **Chaos suite green: 5 hard kills, zero loss, zero dupes, TOAST intact — PG13 and PG17** |
| **v0.2** | ✅ shipped | Parallel CTID snapshot (relpages planning, 8-worker default, exported snapshot, atomic per-partition resume), snapshot→CDC handoff, drain controller with hysteresis + group commit, streamed transactions (proto v2) with per-xid staging and abort isolation |
| **v0.3** | 🟧 experimental | Snowflake sink: JWT + SigV4 multipart, Parquet+zstd via serverless Snowpipe `insertFiles`, CSV.gz snapshot COPY, deterministic filenames, journal + backlog-aware QUALIFY-MERGE. Built, but **the HTTP paths have never run against a real account**. What *is* verified: the Parquet writer (pyarrow reads the files back, NULLs/UTF-8/zstd included), the RS256 JWT (pyjwt validates the signature and claims), SigV4 (matches AWS's published `get-vanilla` vector), and every generated SQL statement and stage file name (unit-tested). What is not: whether Snowflake and S3 accept these requests — endpoint shapes, response parsing, error handling. A live rig is the remaining gate |
| **v0.4** | ✅ shipped | Schema evolution (auto ADD COLUMN, source-dropped columns retained), `status`, `doctor` with severity-based exit codes, `setup-source` (publication reconciliation incl. PG15+ column lists), `/metrics` + `/healthz` on :7644, heartbeat for idle publications (§6.3) with its own preflight, shadow-swap `resync --table` (§7) with the pipeline live, and slot-invalidation → auto-resnapshot (§6.3). Three new rigs; the invalidation one drives Postgres to actually declare a slot `lost` and asserts the changes made during the outage arrive — inserts present, deletes genuinely gone |
| **v0.5** | ⬜ not started | Snowpipe Streaming + `mode=auto`, drain-mode PK-hash parallel apply, io_uring backend |
| **v1.0** | ⬜ not started | Managed-PG matrix (RDS/Aurora/CloudSQL/Azure), PG17 failover slots, no-PK modes, NUMA opt-in, CI-gated published benchmarks |

### Connector breadth (decided 2026-07-27)

Sequenced by testability, because every bug so far came from a rig: a source or
sink that can be stood up in Docker is worth more than one that can only be
reasoned about.

| Phase | Status | Content |
|---|---|---|
| **0a** | ✅ shipped | Prerequisite: state-aware per-PK dedup, and a CDC-rig TOAST fixture that is actually TOASTed. See the bug table in `docs/STATUS.md` — the second entry is why this had to come first, and it blocks MySQL's `binlog_row_image=MINIMAL` and the ClickHouse mask resolution regardless |
| **0b** | ✅ shipped | The seam, in eight steps with the rigs run at each: `Cell`/`RelationInfo` decoupled from the `pgoutput` namespace (`cell.hpp`, `schema.hpp`); a logical-type layer classified by each source's own decoder, so the relation cache and sinks hold no Postgres vocabulary; opaque kind-tagged `Position` (Postgres keeps a plain `uint64` internally — a boundary type, not a per-row one); `[pipeline] name` split from the slot name, defaulting to it so nothing needs migrating; `ISink` + `make_sink()`; `ISource` + `PostgresSource`, which owns receiver, decoder, pivot and heartbeat so the zero-copy contract begins and ends in one class; `SourceOps` routing every verb per source family; and an additive, catalog-guarded `apply_progress` migration. `run_pipeline_loop(ISource&, ISink&, …)` is injectable, which makes the loop's ordering rules testable without a server for the first time — see the hazard note in `docs/STATUS.md`. Zero behaviour change: the seven existing rigs are the regression gate, plus a new upgrade rig that builds the previous revision and requires the current one to migrate its metadata in place and resume |
| **A** | ✅ shipped | Shared sink infrastructure. `HttpClient` captures response headers, initialises curl's global state before any client exists, sets a connect timeout plus a low-speed abort so a large upload is not killed for being large, and gains `send_with_retry` (full jitter, honours `Retry-After`, documented as safe only for requests idempotent by construction). `format/json.*` is a strict RFC 8259 parser that keeps numbers as source text — a 64-bit position is exact past 2^53, where a double stops being — verified differentially against Python's `json` on valid *and* invalid documents, with a libFuzzer target and a deterministic ASan stress pass. `sink/s3_client.*` signs and sends S3 requests, owning the URL and the full header list in one function so a header cannot be signed but not sent (which is exactly how `session_token` came to be inert — see the bug table). `sink/journal.*` is the one change-journal encoder every file-staged sink shares, its file contract asserted by reading it back with pyarrow |
| **B** | ✅ shipped | **S3 sink**, rig-verified against MinIO. A change journal published as Parquet under `<prefix>/<ns>.<table>/lb_schema=<fingerprint>/<first>-<last>-<batch>.parquet`, plus one progress object. The schema directory is keyed on a digest of the column names and types, not on `RelationInfo::epoch` — epoch is an in-process counter that restarts at 1, so it would file one shape under two directories and two shapes under one. `key=value` is Hive partition syntax on purpose, so dataset readers expose the fingerprint as a column; it is prefixed because that becomes a column name and a source column called `schema` would collide. S3 cannot commit data and progress together, so invariant 2 is replaced by progress-object-last ordering plus a **declared reader contract** (row identity `(relation, _LB_LSN, _LB_TXN_SEQ)`; trust only rows at or below the watermark; keep the greatest per key, drop deletes, resolve `_LB_UNCHANGED` from the previous surviving version). The rig *executes* that contract in pyarrow and compares against the source's md5 — including with a deliberately duplicated object present |
| **C** | ✅ shipped | **ClickHouse sink**, rig-verified. A `ReplacingMergeTree(_lb_version, _lb_is_deleted)` per table, sorted on the replica identity and versioned by the commit position, so the engine performs the deduplication a MERGE would do explicitly — the "append with version" and "MERGE upsert" renderings anticipated in `docs/research/research-digests.md`. A plain `UInt64` version is safe because each apply group is collapsed per key first: `(lsn, txn_seq)` does not fit in 64 bits, but after collapsing, one row exists per (key, position). Inserts use RowBinary, which has no escaping matrix at all. **The unchanged-TOAST trap is the design centre**: the engine replaces whole rows, so a placeholder that reached the table would win the version comparison and the merge would discard the row holding the real value — silently, at whatever later moment a merge ran. Every masked cell is therefore resolved before insertion (batch-scoped backfill, then one `FINAL` point lookup per relation per apply, then a loud error naming the remedy) and no placeholder is ever sent. The rig verifies every phase both through `FINAL` and after `OPTIMIZE FINAL`, and disabling the resolution fails it at the first phase |
| **D** | ✅ shipped | **MySQL source**, rig-verified on 8.0. Client protocol, TLS, both auth plugins, binlog event parser and every value decoder hand-rolled — no usable non-GPL C decoder exists, so the hard half is hand-written either way and `mariadb-connector-c` would have saved ~1,500 of ~10,000 lines while importing an LGPL static-linking obligation and having no Alpine static archive. Positions are `file_sequence << 40 | offset` alongside the GTID set: the ordinal orders, the set resumes, and the ordinal alone is not resumable. `gtid_purged ⊄ applied` is the exact analogue of slot invalidation and routes into the same exit 13. The snapshot builds the consistency MySQL does not export — `FLUSH TABLES WITH READ LOCK`, read the position, open every pre-connected worker's `CONSISTENT SNAPSHOT` under that same lock, unlock — with `--no-lock` for managed servers, whose window is doubly delivered and absorbed by the keyed apply, the same fence argument SQL Server's snapshot will use. Verbs: `check` (14 preflights, every silently-wrong server setting refused by name with its fixing statement), `setup-source` (validate-only, and says so — the binlog is server-wide, there is nothing to create), `snapshot`, `run`, `status`, `doctor`. `resync` reuses the shared destination-side machinery — shadow, ACCESS EXCLUSIVE swap, the constraint-name dance, freezing the live progress row — behind a `ResyncShadow` seam, and supplies only the source-side half: a consistent copy under the same FTWRL handshake, and a destination advisory lock standing in for the concurrent-resync guard Postgres gets free from `DROP_REPLICATION_SLOT fails while in use`. Nothing pins the binlog for the catch-up rounds, which is a real difference from a resync slot and is documented rather than hidden. Three rigs; see `docs/STATUS.md` for what each one proves and the eight bugs they found |
| **E** | ⬜ not started | **SQL Server**: FreeTDS, CDC polling, capture-instance rotation, to full verb parity. Blocked on the licensing question below |
| **F** | 🟧 experimental | **BigQuery** and **Databricks**, plus Snowflake finally normalised onto `ISink` so all three are reachable. Both new sinks stage the shared Parquet change journal and MERGE from it — the only shape that needs no row-at-a-time API. BigQuery's exactly-once guard is a **deterministic load-job id** derived from the position range, not the file name: BigQuery answers 409 for a duplicate id, and that holds even when a replay shifts batch boundaries, which is precisely when a file-name guard stops applying. Databricks uses both mechanisms — `COPY INTO` is idempotent by file name on Delta, with the MERGE's `QUALIFY` dedup as the backstop for renamed boundaries. GCS uploads reuse `S3Client` through GCS's S3-compatible XML API, which is the largest single unverified assumption and is named in the banner rather than buried. `ISink` gained `idle_watermark_interval()` for a real cost trap: on-demand BigQuery bills ~10 MB minimum per query, so a ten-second idle advance is ~86k billed queries a day on an idle pipeline; it defaults to five minutes there. **EXPERIMENTAL by construction** — there are no accounts, so every HTTP round trip is unexecuted. What *is* verified: every generated statement, every request payload (parsed by our own JSON parser **and** cross-checked against Python's `json`), the service-account JWT (pyjwt), the Parquet journal (pyarrow), and the deterministic file and job names. `run` starts them and prints the warning; configuring two sinks at once is now refused, because `make_sink` applies the first and the second would be silently ignored |

| **G** | ✅ shipped | **Iceberg v2 sink**, merge-on-read, rig-verified against MinIO with **Spark** as the authority. The reason it exists rather than deferring to the S3 journal: an Iceberg commit is one atomic pointer swap and a snapshot summary carries arbitrary properties, so the watermark rides inside the metadata being committed — **invariant 2 holds literally on an object store**, and `SELECT *` is correct with no reader contract for consumers to implement. Built on two new formats: typed Parquet (per-column physical types, logical annotations, field-ids, required columns) verified value-by-value against pyarrow *and* Spark, and a hand-rolled Avro writer and reader verified against fastavro. The commit seam has two implementations, **both rig-verified** — a filesystem-style catalog whose compare-and-swap is a real `If-None-Match` conditional PUT (probed at startup, refused if the store does not honour it), and an Iceberg REST catalog. It is also the **only object-store sink that accepts a non-Postgres source**: S3 and ClickHouse refuse by name because their keys and progress records are Postgres-LSN-shaped, whereas this one keeps the watermark's kind in the snapshot summary, so MySQL → Iceberg works and is verified. **All three `delete_mode` values now work and are rig-verified** — `equality`, `position` and `copy-on-write` — on the back of a **Parquet reader**, a **manifest reader** and **per-file key bounds**, which together let an apply find where a key already lives without scanning the table. `position` is the first phase with two independent readers: pyiceberg cannot read equality deletes at all, so its scanning the table and agreeing with Postgres is the evidence the mode delivers the portability it promises. `copy-on-write` writes no delete files, asserted directly. The mode is permanent once a table holds delete files and a config that would mix kinds is refused by name. Eight bugs found, and the worst of them — Iceberg's manifest-entry status order, which inverted every rewritten manifest — was invisible to two self-consistent checks and caught only by comparing against the source. See `docs/STATUS.md` |

**Oracle is deferred on a structural conflict, not on effort.** LogMiner needs a client connection, and OCI/Instant Client is closed-source, glibc-only, dynamically linked and licence-gated, so no static musl archive can exist — it contradicts the single-static-binary design point and the aarch64 target in §13. The alternatives are a documented glibc-only build variant or an in-tree TNS/TTC implementation, which would likely exceed the rest of the programme combined. `Position` reserves an `oracle_scn` kind so the decision stays open.

**Unresolved, and needed before Phase E ships:** FreeTDS is LGPL-2.0+ and static linking triggers §6 relinking obligations. This repository has no LICENSE file. MySQL sidesteps the twin obligation for `mariadb-connector-c` by hand-rolling the protocol — which costs little, since the binlog event parser is hand-written either way. Verified: Alpine 3.20 ships no static archive for either library.

**Also deferred from v0.2:** `binary=true` + COPY BINARY. The text path works and is correct; the binary path needs the per-type differential round-trip suite (numeric, timestamps, arrays, bytea) as its gate, and the research is explicit that binary is *not* faster for narrow integer rows — so it wants the per-relation format heuristic (§9) alongside it rather than a blanket switch.

Deliberately deferred past v1: hand-rolled wire protocol (one memcpy vs the walsender ceiling — confirmed correct by the audit), steady-state PK-hash parallel apply (the drain-mode variant ships in v0.5), bounded last-image TOAST cache, two-phase decoding, per-sink independent slots, dictionary vectors in ColumnBatch, Dynamic-Tables normalize executor, and **row-native sealed batches with lazy per-column pivot** for the Pg→Pg passthrough path — every v1 sink format is row-major (COPY tuples, CSV lines, NDJSON), so the eager pivot round-trips two full memory passes; columnar still earns bitmaps/dedup/SIMD-escaping/Parquet, but revisit when profiling shows the passes matter.

### Reconciliation (decided 2026-07-28)

A second product axis, not a feature of the pipeline: **two peers compared**,
where either peer may be a database, a file, or an object store. Design in §17.
Sequenced schema-first, because the type-canonicalisation rules the data
comparison depends on are unit-testable as schema verdicts before they are
load-bearing over a network — and because a wrong canonicalisation reports drift
on a healthy pipeline, which is the failure mode that gets a tool muted.

| Phase | Status | Content |
|---|---|---|
| **R1** | ✅ shipped | The endpoint seam (`recon/endpoint.hpp`), `describe_relation` for Postgres, MySQL and ClickHouse, `inspect` (`--list`, `--json`), and `recon schema` with the dual interchange/comparability verdicts of §17.3, name mapping, key override, column exclusion and the 0/21/22 exit codes. No data is read. 57 unit tests plus `run_recon_schema_rig.sh` on PG13 and PG17 against live Postgres, MySQL 8.0 **and** ClickHouse 24.3 — every endpoint executed, none merely reasoned about — which is what found the two bugs below. Endpoints are reachable as `--left`/`--right` URIs with no config file at all, and default to the configured pipeline's source and sink when a config exists |
| **R2** | ✅ shipped | Canonical rendering (§17.4) and the merge-join engine (§17.5): `recon keys`, `recon rows`, `recon all`, `--explain`, `--where`, `--page`, `--recheck`, kind-aware key ordering, and keyset pagination that is index-served, resumable and shardable. Constant memory: only the differing keys are materialised, bounded by `--max-diffs`. Gated on `run_recon_canonical_rig.sh`, where one hostile fixture in Postgres, MySQL and ClickHouse must produce identical digests **and** match a rendering computed independently in Python; plus `run_recon_data_rig.sh` on PG13 and PG17, which replicates a table with the real pipeline, requires recon to find nothing, then damages the destination three ways and requires exactly those keys in exactly those categories. Both verified non-vacuous by sabotage. Three bugs found — see `docs/STATUS.md` |
| **R3** | ✅ shipped | `recon metrics`: `count`, `distinct`, `nulls`, and `sum`/`min`/`max` on numeric columns, plus declared `[[recon.metric]]` query pairs with `exact` / `tolerance:<n>` / `pct:<n>`. Aggregates are computed in a subquery aliased back to the column's own name, so the *existing* canonical expression applies to the result unchanged rather than growing a second rendering path that could drift. Result sets are sorted locally, so an unordered `GROUP BY` on two engines is not mistaken for a difference. A custom metric requires `Capabilities::arbitrary_sql` and is reported as skipped rather than silently dropped — a check the operator believes they have and does not is the failure mode. Rig phases 10–12 |
| **R4** | 🟧 partial | **CSV/TSV shipped, and Parquet no longer needs DuckDB.** A `parquet://` URI now reads through the project's own `format::ParquetReader` — the one built for the Iceberg sink and verified against pyarrow and Spark — so the **fully static musl artifact, which cannot `dlopen` anything, can reconcile Parquet**, including the S3 sink's own output. It streams one row group at a time into the spilling sort, reports the file's real types (splitting `timestamp` from `timestamptz` on `isAdjustedToUTC`), and inherits the reader's refusals by name. What it cannot read — SNAPPY, dictionary encoding, nested schemas — falls back to DuckDB on a dynamic build, saying on stderr why, and stays a named refusal on a static one. Rig phases 23b–23e, including that the two readers agree on one file and that phase 23b really used the built-in one. The original R4 note follows: |
| | | **CSV/TSV.** RFC 4180 read by record rather than by line (a quoted field holds the record separator), NULL distinguished from the empty string by whether the field was quoted — which is exactly how Postgres' own export writes them — and schema adoption, because a CSV has no types and inferring them is how `00123` comes to be compared against `123`. Verified by exporting a Postgres table to CSV and requiring the table and its own export to compare identical, which is what holds the second (C++) implementation of §17.4 to the first (SQL) one. `--keyless` compares as multisets, ordering by the row digest itself, and both it and the file endpoints sort through an **external merge sort** that spills to `$TMPDIR` — peak memory is the budget, not the input. **Parquet, JSON/NDJSON and xlsx arrive via R5's DuckDB reader** rather than a hand-rolled decoder; a native Parquet reader is still worth building for the static musl artifact, which cannot `dlopen` (see §17.8) |
| **R5** | ✅ shipped (dynamic builds) | DuckDB `dlopen`'d through its stable C API — it brings Parquet, JSON/NDJSON, xlsx **and Iceberg**, the last reading the table the Iceberg sink itself wrote, credentials and endpoint taken from the `[sink.iceberg]` block so a configured pipeline reconciles with no extra setup — — ~200 lines of function-pointer loading, no build-time or CI dependency, one artifact per platform. It brings Parquet, JSON/NDJSON and xlsx. **DuckDB is a reader, not a compute engine**: every value is cast to VARCHAR in SQL and the canonicalisation, digest and sort all happen locally through the same `local_scan` the CSV reader uses, so no fourth SQL dialect had to be written or verified. `--emit-repair-sql` prints statements and never runs them. Rig-verified against Parquet on macOS with DuckDB 1.5.5, including that the built-in and DuckDB CSV readers agree on the same file. **Still unverified: static-musl linkage** — and a static binary cannot `dlopen` at all, so that artifact keeps only the built-in csv/tsv reader |
| **R6** | ✅ shipped | Comparing against a live pipeline (§17.7), the part R2 left as a guessed sleep: `--at-rest`, `--on-lag recheck` as a real watermark wait, and a `REPEATABLE READ READ ONLY` scan per side, on by default. The verdict is now tied to its evidence — `transient (replication lag)` appears only when the watermark was observed to reach the position captured at scan start, and a timed `--recheck` makes the weaker claim it can support. Rig phases 35–41, and each half constrains the other: lag must be reported as lag *and* real damage must not be excused as lag. The snapshot is released before the recheck, which is asserted by requiring a change made after one scan to be visible to the next |

### Control plane (decided 2026-07-28)

An operator surface for a machine running more than one thing at a time. Design
in §18. One verb, `serve`, and two clients of the API it exposes.

| Phase | Status | Content |
|---|---|---|
| **C1** | ✅ shipped | The admin listener grown into a real HTTP server: methods, query strings, bodies read to completion across packets and bounded, handler-chosen status and content type, per-connection timeouts, `FD_CLOEXEC` so a spawned job cannot inherit the socket, and constant-time token comparison. It had **no tests at all** before; it has 25. `/metrics` and `/healthz` are byte-identical, which the rig asserts |
| **C2** | ✅ shipped | The job supervisor: `posix_spawn` into its own process group, output pumped off both pipes and line-capped into the store, `waitpid(WNOHANG)` reaping from the loop rather than a `SIGCHLD` handler (a SQLite lock taken from a signal handler is a deadlock waiting for a quiet afternoon), SIGTERM-then-SIGKILL with the escalation sent to the group, a bounded drain so a grandchild holding the pipe cannot leave a dead job displayed as running, and `(pid, start_tick)` adoption so a reused pid is never mistaken for a job |
| **C3** | ✅ shipped | The API of §18.5, `serve`, and the `jobs`/`start`/`stop`/`pipelines` CLI clients. `run_control_rig.sh` covers 13 phases against a live PG17, including both kill directions. Exit code **23 `control_unreachable`** appended to the taxonomy: nothing is wrong with the pipeline, there is simply no `serve` listening |
| **C4** | ✅ shipped | The dashboard (§18.7): one HTML file, vanilla JS, no npm and no CDN, embedded into the binary by a CMake step so there is no "install the web assets" phase. **Two sections — ingestion and reconciliation — as peers**, sharing one job history. What it offers is read from `/api/capabilities` rather than hardcoded, so a sink added to `Config::sink_table()` or a DuckDB that will not load on this machine both show up honestly. Its render path is exercised against the rig's own live payloads; its *appearance* is still unverified — see `docs/STATUS.md` |
| **C5** | ✅ shipped | The control rig across the whole PG matrix in CI, plus `run_mysql_control_rig.sh` — `serve` supervising a **non-Postgres** pipeline, which turns "nothing in `serve` is source-specific" from an argument into evidence. Its own assertions are the ones only a MySQL source can make: status must not leak Postgres slot vocabulary for a binlog, and a killed job must resume from the GTID set. And a **browser pass**: `tools/browser_check.js` drives the dashboard in headless Chrome over the DevTools protocol, no npm, asserting layout, both colour schemes, the tab and Output click paths, the `.hidden` toggles, and that the page requests nothing off loopback. Three bugs on its first run, all of which left the DOM exactly as the node-level check saw it — see `docs/STATUS.md` |
| **C6** | ⬜ not started | Recon result shapes rendered per mode rather than by recognising common keys |

Warehouse endpoints (Snowflake, BigQuery, Databricks) inherit the EXPERIMENTAL
banner their sinks carry — a recon endpoint against an account nobody has is no
more verified than a sink against it.

## 15. Top risks (owned, not resolved)

1. **Zero-copy use-after-free** — C++ has no borrow checker. Mitigation: pin protocol, const-after-seal, sanitizers + fuzzing in CI as first-class budget.
2. **Backpressure endgame** — beyond the spill cap, pressure becomes WAL retention on the *customer's* primary. No free lunch; mitigation is monitoring both ends loudly and documented `max_slot_wal_keep_size` guidance.
3. **Schema-drift pause pins WAL** — a paused table is a source-side availability risk; alerts say so and `resync --table` bounds the blast radius.
4. **Snowpipe Streaming high-performance API youth** (GA Sep 2025) — file mode is the default precisely so streaming can mature as opt-in.
5. **Scope vs small team** — mitigated by Postgres-sink-first sequencing; Snowflake ships one milestone later on the same batch/watermark machinery.
6. **The drain controller is new complexity** — adaptive feedback loops can oscillate or mask sizing bugs. Mitigations: few inputs (slot lag, ring occupancy, commit latency), monotonic knob maps with hysteresis, every active knob value exported as a metric, and a `--static-sizing` escape hatch that pins tail values.
7. **Recon's false-positive risk is worse than its false-negative risk** (§17.4). Pushdown digests make correctness depend on five engines rendering a value to identical text; one wrong rule reports drift on a healthy pipeline, and an alert that cries wolf gets muted, after which the tool is worse than absent. Mitigations: the canonicalisation is verified differentially against Python rather than against itself, `not_comparable` is a first-class verdict rather than a best effort, floats are excluded unless a tolerance is set, and lag is classified apart from drift by construction.

## 16. Key references

- Polars design principles: https://pola.rs/posts/i-wrote-one-of-the-fastest-dataframe-libraries/
- DuckDB internals: https://www.greybeam.ai/blog/duckdb-internals-part-1 · https://duckdb.org/docs/current/internals/vector.html · Leis et al., *Morsel-Driven Parallelism* (2014)
- Postgres protocol: https://www.postgresql.org/docs/current/protocol-logical-replication.html · protocol-logicalrep-message-formats.html
- PeerDB: https://blog.peerdb.io/parallelized-initial-load-for-cdc-based-streaming-from-postgres · benchmarking-postgres-replication-peerdb-vs-airbyte
- Airbyte's own rework: https://airbyte.com/blog/speed-improvements
- Supermetal CDC benchmark: https://www.supermetal.io/blog/cdc-benchmark-supermetal-debezium-flink
- Snowflake: snowpipe-streaming-high-performance REST docs · data-load-snowpipe-billing (0.0037 credits/GB model, Dec 2025)
- Postgres bulk ingest: https://www.tigerdata.com/blog/benchmarking-postgresql-batch-ingest
- Reconciliation prior art: Percona `pt-table-checksum` / `pt-table-sync` (chunked checksums, replica-side verification) · `data-diff` (Datafold; bisection over key ranges) · Cassandra Merkle-tree repair · Great Expectations (assertion framing, not diffing)

## 17. Reconciliation

> **Status: R1 and R2 shipped and rig-verified; R3–R5 designed, nothing built.**
> `inspect`, `recon schema`, `recon keys` and `recon rows` work against Postgres,
> MySQL and ClickHouse. §17.4's canonical rendering is no longer a proposal: it
> is executed by `run_recon_canonical_rig.sh` against all three engines and
> cross-checked against Python. It also cost three bugs to get there, every one
> of them a plausible claim about how an engine represents a value — so treat any
> *unexecuted* line below the same way. Metrics (§17.6), file endpoints (§17.8)
> and `--emit-repair-sql` are still designs. The verification plan in §17.11 is
> part of the design, not an afterthought to it.

### 17.1 Why this belongs in this binary

Replication answers "is the destination receiving changes?". It never answers
"does the destination hold the same data?" — and those come apart quietly: a
snapshot that raced a DDL, a `MINIMAL` row image that dropped a column, an ETL
job someone else runs into the same table, a sink whose type mapping rounded.
Every CDC deployment eventually grows a reconciliation script, and it is always
worse than the one the replication tool could have shipped, because the tool
already knows both endpoints, both schemas, and where the watermark is.

The second reason is that reconciliation is not only a *CDC* problem. Comparing
an export against a table, last night's CSV against this morning's, a Parquet
dataset against the database it came from — those are the same operation with
different endpoints. So the model here is **two peers, not a source and a sink**,
and the comparison engine is written once against an endpoint interface that a
file satisfies as easily as a database.

This shares the north star rather than diverging from it: one process, one
machine, larger-than-memory by design. A comparison that needs a cluster is out
of scope for the same reason a replication topology that needs one is.

### 17.2 The endpoint model

`ISource` streams a change log; `ISink` writes. Reconciliation does neither — it
reads, symmetrically, from both sides, and half the endpoints it must support
are neither a source nor a sink (a CSV file is not a CDC source; the S3 sink is
something recon has to *read back*). So it gets its own seam, in
`src/lb/recon/endpoint.hpp`:

```cpp
namespace lb::recon {

// Endpoints answer capability questions rather than being switched on by type,
// for the same reason ISink::set_redirect returns bool: a capability answer is
// testable and an RTTI check is not.
struct Capabilities {
  bool digest_pushdown = false;  // can compute md5() over canonical text in-engine
  bool ordered_scan = false;     // can ORDER BY key columns; otherwise we spill-sort
  bool arbitrary_sql = false;    // custom-query metrics are available
  bool describes_types = false;  // has real column types (a CSV does not)
};

class IEndpoint {
 public:
  virtual std::string describe() const = 0;
  virtual Capabilities capabilities() const = 0;

  virtual std::expected<std::vector<QualifiedName>, Error> list_relations() = 0;
  virtual std::expected<RelationDescriptor, Error> describe_relation(const QualifiedName&) = 0;

  // The ordered (key, digest) stream the comparison consumes. One row at a time,
  // never materialised: this is what keeps a billion-row comparison O(1) in memory.
  virtual std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan&) = 0;

  // Second pass: full canonical values for a bounded key set. Turns "row differs"
  // into "amount: left=10.50 right=10.5".
  virtual std::expected<std::vector<RowValues>, Error> fetch(const ScanPlan&,
                                                             std::span<const KeyTuple>) = 0;

  virtual std::expected<MetricValue, Error> metric(const MetricSpec&) = 0;
};

}  // namespace lb::recon
```

`RelationDescriptor` is the one from `schema.hpp` — the same type the relation
cache and every sink already speak. That is the whole reason the Phase 0b seam
was worth building: the logical-type layer that let a sink emit DDL for a source
it knows nothing about is exactly what lets a comparison relate two schemas from
different families.

### 17.3 Schema comparison: two verdicts, not one

Each column pair gets **two independent verdicts**, and collapsing them would be
invariant 3's mistake one level up — they are genuinely orthogonal, and the pair
that proves it is `float64 → float64`, which is perfectly interchangeable and
not reliably comparable.

**Interchange** — can the right-hand type hold every value the left can? Computed
left→right, because that is the replication direction.

| Verdict | Meaning | Example |
|---|---|---|
| `identical` | same kind, same precision and scale | `int64` → `int64` |
| `widening` | right holds everything left can, and more | `int32` → `int64`, `varchar(20)` → `varchar(50)` |
| `representational` | values survive; semantics, sortability or indexability change | `uuid` → `string(36)`, `decimal` → `string` |
| `approximating` | values survive *approximately*; rounds silently rather than erroring | `decimal(18,4)` → `float64` |
| `narrowing` | right cannot hold every left value | `int64` → `int32`, `timestamptz` → `timestamp` |
| `incompatible` | no meaningful mapping | `boolean` → `date` |
| `missing_right` / `missing_left` | column absent on one side | |

`approximating` is separated from `narrowing` deliberately. A narrowing
conversion fails loudly at some value; an approximating one succeeds on every
value and is wrong on most of them, which is far more dangerous and is exactly
the class of defect reconciliation exists to find.

**Comparability** — can these two columns be compared at all, by the mechanism in
§17.4?

| Verdict | Meaning |
|---|---|
| `exact` | canonical text agrees byte-for-byte on both engines |
| `normalized` | agrees after a stated normalisation, e.g. decimal trailing-zero trim |
| `approximate` | only within a tolerance — every float pair |
| `not_comparable` | JSON object key order, arrays, cross-family `interval` |

Beyond column pairs, the schema pass reports three findings that are not about
types at all, and each of them blocks a data comparison rather than merely
annotating it:

- **Key disagreement.** Different key columns on the two sides means there is
  nothing to join on. `[[recon.table]] key = [...]` overrides, because a
  warehouse table frequently has no declared primary key at all.
- **Nullability tightening.** Right is `NOT NULL` where left is nullable: not a
  comparison problem, but a replication failure waiting for its first NULL.
- **Key collation.** See §17.5 — a text key column whose engine-side ordering is
  not byte ordering breaks the merge join *silently*, which is the worst
  available failure mode, so it is refused rather than warned about.

### 17.4 Canonical rendering — the crux, and the risk

Two rows are equal when their columns render to identical text under one shared
canonical form. Every engine must be told, in its own SQL, how to produce that
form. This is the entire correctness surface of the feature: get one rule wrong
and recon reports drift on a healthy pipeline, which is worse than useless
because it trains the operator to ignore it.

**Row assembly is length-prefixed**, not delimited:

```
row_canon  =  ⨁ over compared columns of  ( octet_length(v) || ':' || v )
NULL       →  "-1:"          empty string → "0:"
```

Length prefixing removes the delimiter-escaping problem completely — `('ab','c')`
and `('a','bc')` cannot collide — and gives NULL a representation that no value
can forge, which is the three-state-cell discipline (invariant 3) applied to
comparison. `octet_length` and not character length: byte counts are the only
measure five engines agree on for multibyte text.

Per-kind canonical forms:

| Kind | Canonical form |
|---|---|
| `boolean` | `0` / `1` |
| `int16/32/64` | decimal, no leading zeros, `-` for negative, `0` never `-0` |
| `decimal` | trailing zeros after the point trimmed, then a trailing `.` trimmed; `-0` → `0` |
| `float32/64` | **not exact.** Rounded to `--float-digits` *decimal places* (or to the places implied by `[[recon.table]] float_tolerance`) and then rendered as a decimal; a column with neither set is reported `approximate` and left out of the comparison, which the report states rather than passing over in silence |
| `date` | `YYYY-MM-DD` |
| `time` | `HH:MM:SS[.ffffff]`, trailing zeros in the fraction trimmed |
| `timestamp` | `YYYY-MM-DD HH:MM:SS[.ffffff]`, fraction trimmed |
| `timestamptz` | converted to UTC, rendered as `timestamp`, no offset suffix |
| `interval` | `not_comparable` across families; within a family, the engine's own text |
| `binary` | lowercase hex, no prefix |
| `uuid` | lowercase, dashed |
| `string` | bytes as they are. `CHAR(n)` is right-trimmed under `--char-padding trim` (the default, because the two engines disagree about whether the padding exists) |
| `json` | `not_comparable` by default — object key order and whitespace are not preserved anywhere. `--json-mode text` compares the raw text for anyone who knows their writer is stable |
| `source_native` | compared as text if both sides are text, else `not_comparable` |

The per-engine SQL that produces each of these belongs in one file per family —
`recon/dialect_postgres.cpp`, `_mysql.cpp`, `_clickhouse.cpp` — beside the DDL
renderers that already map the same `LogicalKind` enum. One switch per engine,
no cross-engine conditionals, so adding an engine cannot perturb an existing one.

Three rules that are already known to be traps: Postgres `numeric` renders
`10.50` and needs `trim_scale` (PG13+, which is our floor); MySQL `CAST(d AS
CHAR)` pads to the declared scale and needs the trim done by hand, but only when
a `.` is present; and ClickHouse `toString(Decimal)` keeps the full scale too.
Three engines, three different renderings of the same number — which is the
whole argument for verifying this differentially (§17.11) rather than by reading
the code.

### 17.5 The comparison engine

**Pushdown digests, merge-joined locally.** Each endpoint computes `md5()` over
the canonical text *in-engine* and returns `(key columns, key_digest,
row_digest)` in key order. LightBytes merge-joins the two ordered streams in
constant memory and re-fetches full values only for keys that actually differ.

The wire cost is ~16 bytes per row instead of the row, which is the difference
between a comparison you can run against production over a WAN and one you
cannot. The trade is that it makes §17.4 load-bearing: correctness now depends
on five engines agreeing on a text rendering, rather than on one local
implementation. That is a real cost, taken deliberately, and it is why the
verification plan is differential.

```
left  ──▶ SELECT key…, md5(key_canon), md5(row_canon) ORDER BY key… ──┐
                                                                       ├─▶ merge join ─▶ report
right ──▶ SELECT key…, md5(key_canon), md5(row_canon) ORDER BY key… ──┘    O(1) memory
```

The join emits five counts — `only_left`, `only_right`, `matched_identical`,
`matched_differing`, and `duplicate_key` (a key appearing twice on one side,
which is itself a finding) — plus a bounded sample of keys for each.

**The counts are the answer to "is it broken?". They are not the answer to "fix
it", and `--out` is.** A sample of twenty keys out of two million is not a list
anyone can act on, and truncating it silently is the same failure as a rig that
cannot fail. `--out <file>` writes **every** difference as the join finds it, in
key order, streaming — `--max-diffs` bounds what is printed and never what is
written. With `--explain` the file also carries the per-column values for every
differing row, fetched in batches, not just for the sample. CSV by default,
`--out-format ndjson` for anything machine-read.

The counts stay on stdout regardless, because "2 of 2,000,000" and "1,999,998 of
2,000,000" call for very different responses and neither should need `wc -l` to
tell apart.

The file is long-format — one row per fact, key columns first and named — so a
composite key stays structured and a variable number of differing columns needs
no reshaping:

```
id,change,column,left,right
7,only_left,,,
99991,only_right,,,
11,differs,amount,12.10,12.11
```

NULL is an unquoted empty field and the empty string a quoted one, which is the
convention Postgres' own CSV export uses and the one this project's CSV reader
understands — losing that distinction on the way out would undo the whole point
of §17.4's length-prefixed form.

`recon keys` and `recon rows` are the same engine with a different projection:
`keys` computes no `row_digest` and answers membership only. `recon all` runs
schema, then keys, then rows, stopping at the first stage that makes the next
one meaningless.

**Ordering is by the raw key columns, never by the canonical string.** This is
the single most consequential detail in the engine. Sorting by the concatenated
canonical text would put `10:abcdefghij` before `2:ab`, and — far worse — no
index can serve that ordering, so both engines would sort their entire table on
every run. Instead each side is told `ORDER BY k1, k2, …` on the real columns,
which an index can produce, and the merge join compares a `KeyTuple` with a
**kind-aware comparator**: numeric comparison for integers and decimals, byte
comparison for strings and binary, ISO-lexical for dates.

The comparator and the engines' `ORDER BY` must agree, or the merge join walks
straight past matching rows and reports every one of them as missing on *both*
sides — a total false positive with no error anywhere. Two consequences:

- Text key columns are ordered by bytes: `COLLATE "C"` on Postgres,
  `COLLATE utf8mb4_bin` on MySQL, native on ClickHouse. The scan **forces** this,
  so what a column declares is irrelevant — an earlier draft of this section said
  a non-byte-ordering collation would be refused, which would have refused almost
  every real Postgres text key for no reason.
- What cannot be forced is two sides whose bytes are different bytes, and that is
  the finding: a MySQL column states its charset in the collation name, so a
  `latin1` key against a UTF-8 peer is caught. A Postgres collation name is a
  *locale* (`en_US.utf8`) and says nothing about encoding — that is a
  database-wide property — so no charset is read from it. Reading one anyway
  yields `en`, which compares unequal to `utf8mb4` and turns every ordinary
  cross-engine text key into a false warning. That is a bug this has already had.
- An endpoint with no verified byte-ordering collation (the warehouse sinks) is
  refused for a text key rather than assumed.
- The rig for this must contain keys that sort differently under `en_US` and
  `C` — `a`, `A`, `_a`, `ä`, `Z` — because under any other fixture the bug is
  invisible. It must also compare a UTF-8 text key on *both* sides: a fixture
  where only one side is exotic cannot tell a correct charset rule from one that
  fires on everything, which is how the first version of the rig passed with the
  rule deliberately broken.

Key ordering also buys `--resume-from <key>` and `--key-range lo:hi`, so a large
comparison can be interrupted, chunked, or run in parallel shards by hand. A
range is `(lo, hi]` — lo exclusive, hi inclusive — deliberately complementary, so
consecutive shards tile. Two exclusive ends would make the boundary key vanish
from both `:500` and `500:` while each shard reported itself clean, which is the
quietest possible way to lose a row; the rig therefore asserts that four shards
sum to the whole table rather than merely that one of them is the right size.

**Endpoints that cannot order** (CSV, Parquet, anything read as a file) sort
locally with an external merge sort against the existing `[limits] memory`
budget, spilling to the scratch directory. **Endpoints that cannot digest**
return canonical values and LightBytes hashes them in-process — correct, and
honest about costing the full row on the wire.

**Keyless mode.** With no usable key on either side, `--keyless` sorts by
`row_digest` itself and merge-joins on that, which answers "do these hold the
same multiset of rows?" exactly and can name differing rows by content, though
not by identity. This is the common case for CSV-vs-CSV.

### 17.6 Metrics and custom queries

Aggregate comparison needs none of the above machinery and should not pay for
it: `count`, `distinct(col)`, `null_count(col)`, `min/max/sum(col)` push down as
one query per side. Custom pairs are declared, not inferred:

```toml
[[recon.metric]]
name    = "revenue_by_day"
left    = "SELECT d, sum(amount) FROM orders GROUP BY d"
right   = "SELECT d, SUM(amount) FROM ORDERS GROUP BY d"
compare = "tolerance:0.01"     # exact | tolerance:X | pct:X
```

Two rules. A custom query is compared as a *result set* under the same canonical
rendering as a table, so a one-row aggregate and a thousand-row group-by work
identically. And a custom metric requires `Capabilities::arbitrary_sql`, so a
CSV endpoint reports it unavailable rather than half-implementing SQL — unless
DuckDB is loaded (§17.8), in which case it gains the capability.

### 17.7 Comparing against a live pipeline

A destination that is legitimately behind will report differences that are not
drift, and a tool that cannot tell those apart gets muted within a week. Recon
therefore reads the sink's watermark — `ISink::read_watermark()`, already there
— and the source's current end position before it starts.

**What R2 shipped** is `--recheck` (and `--recheck-after <seconds>`): a second
look, not a watermark wait. After the first pass it re-reads only the differing
keys — bounded by `--max-diffs`, so a point lookup each rather than a second scan
— and reports how many are still differing. A destination that was merely behind
has caught up; one that is wrong has not.

That is weaker than the design below and it is what the plumbing supports:
reading the sink's watermark needs the pipeline's own config, and recon
deliberately runs against two bare URIs with no pipeline at all. The failure mode
worth guarding is a recheck that forgives everything, so the data rig rechecks a
difference that is genuinely permanent and asserts it is still reported.

**Shipped since:** `--on-lag recheck` as a watermark wait, `--at-rest`, and the
`REPEATABLE READ` scan. All three are rig-verified in `run_recon_data_rig.sh`
phases 35–41.

`--on-lag recheck` captures the source's end position *before* the scan, then
after it waits (bounded by `--lag-timeout`, 60s) for the sink watermark to reach
that position. Everything that existed at scan start is then durably applied, by
invariant 1, so a difference that survives is drift and one that resolved was
lag. The report says which, and — the part that matters — **only says
`transient (replication lag)` when the watermark was actually observed to
arrive**. A plain `--recheck` still exists and still sleeps for a guessed number
of seconds; it now makes the weaker claim its evidence supports, because "the
difference went away while I was asleep" is not the same statement.
`watermark_confirmed` is in the `--json` payload for the same reason: it changes
what the other two numbers mean.

`--at-rest` refuses to compare at all until the watermark covers the source's
end, exiting **22** (`could not tell you`) rather than 21, having compared
nothing. Its precondition is real and is stated in the refusal: it waits for the
end of the source's *log*, so it needs a pipeline that is running, and on an idle
publication it needs the heartbeat (§6.3) — a stopped pipeline never arrives
however long the timeout, and saying so is the difference between a usable
message and a stuck operator.

Both read the destination's watermark, so both need a pipeline; against two bare
`--left`/`--right` URIs they refuse by name rather than doing nothing quietly.

The scan now runs inside one `REPEATABLE READ READ ONLY` transaction per side
(`IEndpoint::begin_consistent_scan`), **on by default**, with
`--no-consistent-scan` to opt out for a very large table where holding the
transaction open costs more vacuum delay than the operator wants. Two rules with
teeth: the snapshot is released before any recheck — a recheck inside the same
snapshot re-reads the same bytes and can only ever answer "still differing",
which would make the whole lag verdict a constant — and `--explain` stays inside
it, so it names the values the comparison actually saw.

### 17.8 File endpoints, and where DuckDB sits

CSV/TSV and Parquet are **in the core binary**. Everything else is DuckDB's, and
DuckDB is loaded at runtime rather than linked.

*CSV* is a few hundred lines of RFC 4180, and it is shipped. A file cannot be
asked to order its own rows, so the endpoint reads it, canonicalises each row and
sorts the `(key, digest)` pairs through `recon/spill.*` — an external merge sort
that accumulates to a byte budget, writes each sorted batch to an unlinked
temporary file, and k-way merges the runs on read. Peak memory is the budget
rather than the input, which is what the north star's larger-than-memory claim
requires. The budget defaults deliberately low (64 MiB) so ordinary use exercises
the spill path: a branch that only runs on a customer's biggest table is a branch
nobody has tested.

It also carries the one opinionated default worth arguing about: **a CSV has no
types, and inferring them is how `00123` comes to be compared against `123`.**
So columns are `string` unless the *other* side has real types, in which case
its schema is adopted and the CSV is cast to it (`--adopt-schema left|right|none`,
defaulting to whichever side has `describes_types`). Comparing a CSV against a
table is the single most common reconciliation there is, and adopting the
table's types is what makes it give the right answer by default.

*Parquet* now works, through DuckDB. A native in-core reader is still worth
building and is not built. It earns core inclusion twice over. The thrift codec and the footer
structures are already in tree for the writer, so the read path is a decode
loop rather than a new format; and it lets recon read the S3 sink's own output
back and compare it against the source, which is a self-check nothing else in
the project can currently perform. Scope is deliberately narrow — flat schemas,
`PLAIN` and `RLE_DICTIONARY`, snappy/zstd/uncompressed — with a hard error
naming the encoding for anything else. A recon tool that silently mis-decodes is
worse than one that refuses.

*DuckDB* covers the tail: Parquet, Iceberg, xlsx, ndjson, and SQL over files. It is
`dlopen`'d through its C API — roughly 200 lines of function-pointer loading —
rather than linked, which keeps **one artifact per platform** instead of a
`lightbytes` and a `lightbytes-full` whose users would reliably download the
wrong one. File formats light up when `libduckdb` is present and a clean error
names the fix when it is not. No build-time cost, no CI cost.

It is deliberately only a **reader**. Every column is cast to VARCHAR in SQL and
the canonicalisation, digest and sort happen locally, through the same
`local_scan` the built-in CSV reader uses. Pushing the digest down would have
meant writing and verifying a fourth SQL dialect — a fourth column in the
differential fixture, a fourth engine in the canonical rig — to buy throughput on
data that was never on a wire. Two things that cost, both found by running it:
DuckDB renders an instant in the machine's local timezone, so the session is
pinned to UTC exactly as MySQL's is; and its CSV reader defaults
`allow_quoted_nulls` to true, collapsing a quoted empty field to NULL — the one
distinction a CSV can express and this tool exists to preserve — so it is opened
with the flag off, and a rig phase requires the two CSV readers to agree on the
same file.

The honest limit: **a fully static musl binary cannot `dlopen`**, so the static
artifact tops out at core formats. That is the right trade — the static build
exists for "drop one file on a box", and the person reconciling an Excel export
is on a workstation — but it goes in the `--help` output and the endpoint's
error message, not in a footnote. Two things remain **unverified** and must not
be stated as fact until a build proves them: that DuckDB static-links on musl at
all, and that the `excel` extension can be bundled rather than autoloaded from
`extensions.duckdb.org` (offline hosts are the normal case for this tool).

### 17.9 Surface

```
lightbytes inspect  --table public.orders [--side left|right] [--json]
lightbytes recon schema  --table public.orders          # only what differs; --all for the rest
lightbytes recon keys    --table public.orders
lightbytes recon rows    --table public.orders [--explain] [--max-diffs 100]
lightbytes recon metrics --table public.orders
lightbytes recon all     --table public.orders
```

Endpoints default to the configured pipeline — left is `[source.*]`, right is
`[sink.*]` — so an existing deployment reconciles with no new configuration at
all. Otherwise they are declared, or given inline as URIs for ad-hoc use with no
config file, which reconciliation needs far more than replication does:

```sh
lightbytes recon rows \
  --left  'postgres://user@prod/app#public.orders' \
  --right 'csv:///data/export/orders.csv'
```

```toml
[recon.left]
kind = "postgres"
dsn  = "postgres://replicator@prod-db:5432/app"

[recon.right]
kind = "csv"
path = "/data/export/orders.csv"

[[recon.table]]
left            = "public.orders"
right           = "ORDERS"          # name mapping, both directions
key             = ["order_id"]      # required where the right side declares no PK
exclude_columns = ["etl_loaded_at"] # destination-only bookkeeping is not drift
float_tolerance = "1e-9"
where           = "created_at >= '2026-01-01'"
```

Output is a human table by default and `--json` for automation. Exit codes
append to the taxonomy in `error.hpp` — never renumber:

- `21 recon_mismatch` — the comparison ran and found differences.
- `22 recon_incomparable` — it could not run: keys disagree, or a compared
  column is `not_comparable` and `--force` was not given.

The split matters operationally. "Found differences" and "could not tell you"
are different alerts, and a monitoring script that cannot distinguish them will
treat the second as the first exactly once.

### 17.10 Non-goals

**Recon never writes to either side.** Invariant 6 is not suspended because the
verb sounds administrative. `--emit-repair-sql` prints statements for a human to
read and run; nothing applies them. A tool that both decides what is wrong and
fixes it has no independent check on its own canonicalisation, and §17.4 is
precisely the part most likely to be wrong.

Also out: distributed execution, fuzzy or approximate matching, and comparing
against a point in the past that neither endpoint retains.

### 17.11 How this gets verified

The canonicalisation matrix is a set of claims about five engines, and this
project's record is that claims of that shape are wrong until executed. So:

1. **Differential canonicalisation.** One hostile fixture — negative zero,
   `10.50`, `1e-7`, empty string vs NULL, `CHAR(10)` padding, four-byte UTF-8,
   embedded delimiters and backslashes, `DATETIME(3)`, a pre-1900 date, a
   1970-boundary timestamp in three zones — loaded into Postgres, MySQL and
   ClickHouse. Every engine's `md5(row_canon)` must equal every other's **and**
   must equal one computed independently in Python. Agreeing with ourselves is
   not evidence; that is the pyarrow/pyjwt rule applied here.
2. **`run_recon_schema_rig.sh`** — PG↔PG, PG↔MySQL, PG↔ClickHouse over a table
   built to hit every verdict in §17.3, asserting the verdict *and* the exit
   code.
3. **`run_recon_data_rig.sh`** — replicate a table with the real pipeline,
   assert recon finds zero differences; then update *n* rows, delete *m* and
   insert *k* directly on the destination, and assert recon names exactly those
   keys in exactly those categories. Both halves are mandatory: a recon that
   always answers "identical" passes the first one.
4. **The collation trap**, as its own phase, with the key set from §17.5.
   Removing the byte-ordering clause must fail the rig.
5. **Lag versus drift.** Recon a pipeline mid-stream and assert the differences
   classify as `transient`; stop the pipeline, corrupt a row, assert `drift`.
6. **Self-check.** Publish a table through the S3 sink, then recon the source
   against the resulting Parquet. This uses the tool against its own output and
   would have caught the `session_token` and `_LB_UNCHANGED` classes of bug from
   the outside.

## 18. The control plane

Every verb in §12 is a one-shot foreground process. `run` blocks until it is
killed; `snapshot`, `resync` and `recon` block and exit. That is the right shape
for a thing driven by systemd or a CI job, and the wrong shape for an operator
watching two pipelines and a reconciliation at once: there is nothing long-lived
to ask, and no record of what already ran.

`lightbytes serve` is that missing piece. It is one more verb in the same binary.

### 18.1 A supervisor is not an orchestrator

The north star in §2 rules out clusters, brokers and orchestrators. This does not
reintroduce one, and the distinction is worth being precise about, because
"control plane" is exactly the phrase under which a scheduler usually arrives.

What `serve` is: one process, on one machine, that starts the same commands an
operator would have typed, on that machine, and remembers what happened. It has
no notion of a second host, no scheduler, no leader election, no queue, no
reconciliation loop over desired state. **It never starts a job on its own
initiative** — not on a timer, not on failure, not on boot. Every job in its
history was asked for by a human or an HTTP client, which is what makes the audit
trail meaningful.

What it is not: a replacement for systemd or Kubernetes. If a pipeline should
come back after a reboot, that is still their job, and `lightbytes run` under a
unit file remains the recommended production shape. `serve` is the
single-machine, single-operator surface — `duckdb -ui`, not a control server for
a fleet.

### 18.2 One contract, two surfaces

```
lightbytes serve --state ./lightbytes.db --port 7644
   │
   ├── fork/exec  lightbytes run   --config …          (pid 101)
   ├── fork/exec  lightbytes recon schema --table … --json  (pid 102)
   ├── SQLite: pipelines, jobs, captured output, settings
   └── HTTP :7644  /api/* + /metrics + /healthz + /  (dashboard)
```

The JSON API is the contract. The dashboard is a client of it, and so are the
new CLI verbs — neither surface can do something the other cannot, and it is the
API the rigs exercise, never the HTML. A dashboard that reached past the API into
the store would be a second implementation of every rule in it.

### 18.3 Jobs are child processes

Not threads. Three reasons, in order of weight:

1. **Blast radius.** A pipeline that aborts, exhausts its memory budget or is
   SIGKILLed must not take the control plane down with it. In-process, the
   dashboard dies exactly when it is most needed.
2. **It reuses the recovery path that is already proven.** Invariant 5 makes
   recovery the startup path, and the CDC rigs hard-kill the pipeline five times
   per run. Supervising processes inherits all of that; supervising threads would
   need a second, unexercised story for partial failure.
3. **The dashboard runs the command an operator would have typed.** That is the
   only durable way to stop the two surfaces drifting apart.

The cost is pid plumbing, and one specific hazard it brings:

> **A pid does not identify a process.** Pids are reused, and after a reboot they
> are reused from the beginning. A supervisor that restarts and re-adopts every
> stored pid will eventually list a stranger's process as a running job and offer
> a button that kills it. Every job therefore stores `(pid, start_tick)` — the
> OS's own start time for that pid — and both must match before it is adopted.

On restart, `serve` reconciles: a job whose pair still matches is adopted for
**observation only** (it was reparented to init when the previous supervisor
died, so `waitpid` can never reap it and its exit status is gone); everything
else becomes `orphaned`, which is the honest state — not succeeded, not failed,
but "ran, and nobody was left to see how it ended".

### 18.4 State: SQLite, and nothing authoritative in it

§13 admits SQLite as "scratch state, non-authoritative only", and the control
plane is the first thing to use it. The condition is absolute: **no watermark, no
position, no slot state, no partition ledger, ever.** Invariant 1 makes the
destination the sole authority on what has durably been applied, so every
replication fact the dashboard renders is read live, on the request that renders
it. Delete the file and you lose history and registrations; you do not lose
correctness.

The temptation this refuses is caching a position to make the page quicker. A
stale watermark is worse than no watermark, because it is a number a human can
read and believe.

It is not vendored. The reason to vendor would have been the static build, and
that reason was measured rather than assumed: Alpine's `sqlite-static` ships
`libsqlite3.a` and the macOS SDK carries libsqlite3 outright. Taking ~10 MB of
amalgamation on an untested "the distro probably lacks it" is precisely the
mistake that parked `static-musl` for a milestone.

### 18.5 Surface

```
GET    /api/capabilities               what THIS build can do (see below)
GET    /api/pipelines                  list, each with its source → sink
POST   /api/pipelines                  register (config path, or inline TOML)
GET    /api/pipelines/{id}/status      live status() — lag, watermark, slot health
GET    /api/pipelines/{id}/check       live preflights
GET    /api/pipelines/{id}/doctor      findings with remediation
POST   /api/pipelines/{id}/jobs        {verb, args} — see the verb table below
GET    /api/jobs?state=&pipeline=      history, each recon run carrying its verdict
GET    /api/jobs/{id}                  one job
GET    /api/jobs/{id}/log?from=<seq>   incremental tail
POST   /api/jobs/{id}/stop             SIGTERM, then SIGKILL after a grace period
GET    /api/settings · PUT /api/settings
```

Verbs, and the arguments each accepts — an allowlist, and typed:

| Verb | Arguments |
|---|---|
| `run` | none (`--admin-port 0` is forced: the child must not fight `serve` for the port) |
| `snapshot` | `resume`, `workers` |
| `resync` | `table` (required), `drop_replaced` |
| `check` | none |
| `inspect` | `table` (absent means `--list`), `side` |
| `recon` | `mode` (schema/keys/rows/metrics), `table`, `right_table`, `left`, `right` (URIs), `where`, `explain`, `keyless`, `show_all_columns`, `emit_repair_sql`, `max_diffs`, `force` |

`recon`'s `left`/`right` are what make the second axis reachable from the API at
all: either peer may be a database, a file or an object store, and a URI is the
only complete description of one. `--emit-repair-sql` is exposed deliberately —
it prints statements and never applies them (§17.10, invariant 6), so the
operator would otherwise have to drop to a shell for the output they most want.

**`/api/capabilities` exists so the surface never lies about itself.** The sink
list is generated from `Config::sink_table()` — THE list — so a sink added there
appears without anyone remembering to update a form. The recon endpoint list
depends on whether `libduckdb` can be `dlopen`'d *on this machine*: a fully
static binary cannot dlopen anything (§17.8), so a page that offered a Parquet
comparison there would be confidently wrong. Asked, not assumed.

`/metrics` and `/healthz` keep their existing behaviour byte for byte: they are
a shipped Prometheus contract, and this listener is the one serving them.

Reconciliation is just another verb. `serve` spawns `lightbytes recon schema
--table … --json` and stores the result beside the job, so the control plane
links against no recon internals. Exit codes 21 and 22 are recorded distinctly,
because §17.9 is explicit that "found differences" and "could not tell you" are
different alerts.

### 18.6 Exposure

This API starts processes, so the default is the strict one: **loopback only.**
Binding anywhere else is refused unless a token is set, and with a token every
`/api/*` request must carry it. No endpoint accepts a shell string — the verb is
an enum and its arguments are typed — and there is no shell anywhere in the spawn
path, so nothing here can be made to mean something else by quoting.

`/healthz` stays unauthenticated, because a health check that needs a credential
is a health check that fails for the wrong reason.

### 18.7 The dashboard: two axes, side by side

One `dashboard.html`: vanilla JS, no framework, no npm, no CDN, converted to a
`constexpr std::string_view` by a CMake step so it ships inside the binary. There
is no "install the web assets" phase, and nothing is fetched at load — which
matters because an air-gapped host is the normal case for this tool, and a page
that reaches for a CDN is blank there.

**Two sections, because the product has two axes and they are peers** — not one
nested inside the other:

- **Ingestion.** Every pipeline as `source → sink`, read from its config so an
  operator does not open the TOML to learn what connects to what. Live lag, what
  the capture is retaining *in that source's own vocabulary* (a Postgres slot
  pins WAL; a MySQL binlog expires on the server's own schedule — calling both
  "slot" would hide the most important operational difference there is), the
  destination watermark, and start/stop/snapshot/resync/check.
- **Reconciliation.** A comparison built either from a registered pipeline
  (source ↔ sink, which needs no extra configuration) or from two endpoint URIs
  the operator names — a database, a file, an object store. Mode, table, right
  table, a shared predicate, and the `explain`/`keyless`/`all`/repair-SQL
  switches. Findings render as a table: severity, column, message, with counts as
  chips. Anything the renderer does not recognise is shown as formatted JSON
  rather than dropped, because a panel that silently omits a finding is worse than
  one that shows it raw.

Both kinds of run share **one job history**, tagged `ingest` or `recon`. That is
what makes "the pipeline was still catching up when that comparison ran" visible
at all — §17.7's lag-versus-drift question, answerable by looking rather than by
remembering.

What the page offers is asked, never assumed: it reads `/api/capabilities` and
renders the modes and endpoints *this* build reports. Polling, not websockets —
`/api/jobs/{id}/log?from=N` exists precisely so a short poll suffices.

The render path is exercised by `tests/integration/tools/check_dashboard.js`,
which runs the page's own script under node against the payloads the rig's live
`serve` just produced. It cannot see layout or CSS and does not claim to; what it
covers is the failure most likely to go unnoticed — a render function that throws
on a shape the server actually produces, leaving a panel stuck on "loading…".
- SIMD: github.com/google/highway · simdjson.org · lemire.me (UTF-8, number parsing, integer decoding) · rigtorp.se/ringbuffer
