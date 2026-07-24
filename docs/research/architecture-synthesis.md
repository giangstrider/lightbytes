# LightBytes — Chief Architect Synthesis

## 1. Scorecard

Scale 0–10. All three proposals converge on the same research-derived skeleton (single static C++23 binary, pgoutput-only, zero-copy arenas + refcounted immutable ColumnBatch, SPSC rings, exported-snapshot CTID-parallel COPY, UNLOGGED-staging+MERGE Postgres sink, pure-REST Snowflake, destination-anchored watermarks). Scores reflect where they differ.

| Dimension | Throughput-first | Correctness-first | Operations-first |
|---|---|---|---|
| Raw performance ceiling | **9.5** | 8.5 | 8.0 |
| Correctness / exactly-once soundness | 7.5 | **9.5** | 8.5 |
| Operational simplicity | 6.5 | 7.5 | **9.5** |
| Implementability (small team) | 6.0 | 7.0 | **8.0** |
| **Total** | 29.5 | 32.5 | **34.0** |

**Throughput-first.** Best data plane: fused byteswap-copy, undecoded binary pass-through ("do no work"), encoder-pool-scales-compression insight, NUMA arenas, pipelined MERGE details, and the most honest framing that the walsender (100–300 MB/s) is the true ceiling. Weakest on exactly-once specifics (file-mode dedup via a `_lb_load_log` MERGE guard is weaker than deterministic filenames + load history; no LSN tiebreaker column; TOAST mask mechanics under-specified) and heaviest for a small team (NUMA machinery, two Snowflake formats, widest tuning surface, aggressive defaults like 75% RAM and up-to-32 snapshot workers).

**Correctness-first.** The soundest failure-mode reasoning: the single invariant ("destination is sole authority; slot never advances past destination durability"), deterministic stage filenames replayed byte-identically against Snowflake's 64-day COPY load history, `_lb_txn_seq` as a total-order tiebreaker, CASE-on-unchanged-mask MERGE for TOAST, per-subXid Stream Abort, shared spill budget rather than per-xid caps, and preflight RI validation (a missing replica identity breaks the *source*). Slightly conservative data plane (256 KB blocks, single pivot thread) costs little given the walsender ceiling. Ops story is good (error taxonomy, ~30 preflights) but has no CLI/product surface.

**Operations-first.** The only proposal with a product: `check / run / snapshot / status / doctor`, error taxonomy wired into logs/metrics/exit codes, alert thresholds with explanations, shadow-table per-table resync, "defaults are the product," and the only one that de-risks scope explicitly (Postgres-sink-first, per-sink feature flags). Two defects: `ON_ERROR=CONTINUE` as the Snowflake default (silent row loss is corruption, alerting notwithstanding) and PK dedup placed at pivot time (would strip rows from the Snowflake journal, destroying the audit trail the QUALIFY-dedupe design depends on).

**Verdict:** ops-first wins as a product, correctness-first wins as a design, throughput-first wins as a data plane. The synthesis is: **correctness-first's invariants and checkpoint machinery, throughput-first's data plane, operations-first's shell, defaults, and scoping.**

---

## 2. Final Architecture

### 2.1 Identity (unanimous — adopted without change)
Single static C++23 binary, one process per pipeline, no broker/orchestrator/JVM. libpq for auth/TLS/SCRAM/CopyBoth with all pgoutput parsing in place on returned buffers. pgoutput only; negotiate highest proto_version, `binary=true`, `streaming=on`, `messages=true`, TWO_PHASE off in v1, FAILOVER on PG17+. Vendored: highway (HWY_DYNAMIC_DISPATCH), simdutf, fast_float, xxHash/XXH3, hardware CRC32C, zstd/libdeflate, libcurl+OpenSSL, SQLite (non-authoritative scratch only), simdjson, toml++. Interpreted per-column function-pointer plans compiled per relation epoch; no JIT. epoll/kqueue default, io_uring runtime-detected optional (Docker seccomp). One TOML config + env overrides.

### 2.2 Governing invariant (correctness-first, verbatim)
A destination is the sole authority on what it has durably applied; the slot advances only to `min(sink durable LSNs)`; `confirmed_flush_lsn` is never trusted for dedup. Exactly-once = at-least-once delivery + idempotent, watermark-guarded apply. Watermarks: PG sink — `lightbytes.apply_progress(pipeline_id, last_applied_commit_lsn, last_batch_id)` updated in the same transaction as data; Snowflake streaming — channel offset token `{commit_lsn:%016llX}/{batch_seq}`; Snowflake files — **deterministic filenames** `{table}_{first_lsn}_{last_lsn}_{seq}.csv.zst` (crash-replay yields byte-identical names that COPY load history refuses) plus `(_lb_lsn, _lb_txn_seq, _lb_batch_id)` on every journal row so MERGE dedupes anything that slips through. On restart: resume from min sink watermark; each sink drops events ≤ its own watermark. Feedback advances to keepalive end-of-WAL when publications are idle.

### 2.3 Thread topology
- **T0 Receiver** — owns the single never-reconnected replication connection (reconnect re-reads from restart_lsn: latency cliff). Does I/O only: frame classification, keepalive answers, and Standby Status Updates on an independent 10 s timer (immediately on replyRequested), reading an atomic flushed-LSN published by sinks. Feedback lives on T0's timer, not a separate thread — T0 never blocks on rings (backpressure = stop reading), so keepalives always beat wal_sender_timeout. *(Throughput/ops win over correctness's fused receiver+parser; throughput/correctness win over ops's dedicated feedback thread.)*
- **T1 Decode/Assemble/Pivot** — zero-copy pgoutput parse, relation cache + schema epochs, per-xid staging with spill, row→columnar pivot. Fused on one thread (parse is memcpy-bound; walsender is the ceiling); a second decode thread stays a config option. *(Throughput/ops win over correctness's separate pivot thread.)*
- **T2..Tk Per-sink encoders** — thread-owned disjoint per-table state (no locks). Snowflake encoder pool scales (default 2) because zstd at ~0.5–0.8 GB/s/core is the CPU bottleneck; scale by streams, never by multithreading one zstd context. *(Throughput.)*
- **Tn Committers** — one per sink connection; executes staging/MERGE/checkpoint txn or COPY INTO/appendRows; publishes durable LSN. Single writer connection default = cross-table commit-order consistency; `parallel_apply=per_table` opt-in with loud consistency-downgrade documentation.
- **Uploader pool** — 4 threads, curl-multi (network-bound). *(Correctness/ops win over throughput's 2.)*
- **Ta Admin** — HTTP listener, pg_replication_slots poller (15 s), schema-evolution barrier coordination.
- Rings: rigtorp SPSC, cache-line-padded, elements are pointers to refcounted immutable batches, never rows. Pinning/NUMA ship together as opt-in; single-socket default is unpinned. *(Ops wins defaults; throughput's NUMA machinery kept behind a flag.)*

### 2.4 Data plane
1 MiB receive arena blocks *(throughput/ops win over 256 KB)*, 64-byte aligned, 64-byte readable tail padding, intrusive refcounts; sealed batches pin blocks; recycle at refcount zero; const-only views after seal; ASan/TSan + parser fuzzing mandatory in CI. 16-byte German-string cells, kind ∈ {value, NULL, unchanged_toast} × {text, binary}. ColumnBatch: Arrow-compatible, validity bitmap + **separate unchanged-TOAST bitmap** (first-class third state), i32 offsets + varlena arena, constant vectors for `_lb_op/_lb_commit_lsn/_lb_commit_ts/_lb_txn_seq` *(txn_seq adopted from correctness — required for order-insensitive dedupe)*, header {relOid, schema_epoch, lsn_range, batch_id}. Fused big-endian byteswap in the single pivot copy (highway). Flat batch, no internal 2048-row sub-vectors *(simplicity over ops's DuckDB-style chunking)*.

**Seal triggers:** 4096 rows | 8 MB | 200 ms linger | source-txn boundary | schema-epoch change *(correctness's middle ground; throughput's L2-residency argument rules out ops's 32K/16 MiB)*. Timer-flushed small batches are designed and benchmarked as the common case.

**Large transactions:** per-xid staging under a shared budget (default 40% of global memory budget) with zstd-framed spill, cap default 10 GiB *(correctness's shared-budget model wins over ops's per-xid 128 MiB caps; ops's smaller cap default wins over 20 GB)*; Stream Abort discards exactly the aborted subXid.

**Memory budget:** 70% of cgroup limit when one exists (dedicated container), else min(1 GiB, 25% host RAM) (shared host) *(synthesis of correctness + ops)*. At 80%, receiver stops reading; pressure valve is deliberate, loudly-metered slot lag — never OOM.

### 2.5 Postgres sink
Per group-commit batch (≤50K rows / 500 ms *(correctness)*, whole source transactions only, single writer): per-PK dedup keep-last in (LSN, txn_seq) order **at sink apply time, PG sink only** — never at pivot, because the Snowflake journal must receive all rows *(explicit reversal of ops's stage-4 placement)* → COPY BINARY from column buffers (binary cells pass through undecoded) into persistent UNLOGGED per-table staging (tool schema, autovacuum off, TRUNCATE per batch) → one MERGE per table with `WHEN MATCHED AND op='D' THEN DELETE` / `UPDATE SET col = CASE WHEN unchanged_mask THEN target.col ELSE staged.col END` *(correctness's TOAST protection)* / `WHEN NOT MATCHED AND op<>'D' THEN INSERT`; PG13/14 fallback DELETE USING + ON CONFLICT → apply_progress UPDATE → COMMIT with `session_replication_role='replica'`. TRUNCATE/MERGE/checkpoint pipelined (PQpipelineSync); COPY never inside pipeline mode. <1K rows: skip staging, pipelined prepared statements. Text COPY fallback per type kept permanently working. No-PK tables: append-only/soft-delete, or RI FULL + PG16+ covering index with documented lag-spiral warning. MERGE retry loop + sole-writer documentation.

### 2.6 Snowflake sink
Pure REST (RS256 JWT, SQL API v2, hand-rolled SigV4 multipart to customer external stage; libsnowflakeclient optional vendored fallback for bucket-less users, off by default). **Default mode: file; streaming opt-in; `auto` arrives in v1.0** *(ops's safe default, correctness's config surface, throughput's auto deferred)*. File mode: SIMD-escaped CSV + zstd, 100–250 MB (snapshot) / ~32 MB (CDC) files, deterministic names, COPY INTO append-only journal `<table>__lb_journal` with MATCH_BY_COLUMN_NAME and **ON_ERROR=ABORT_STATEMENT default** *(correctness wins; CONTINUE is opt-in and its rows_error_count is a first-class alert per ops)*. Streaming mode: high-performance Snowpipe Streaming REST, NDJSON ≤4 MB, zstd Content-Encoding, offset token = LSN/seq, PK-hash channel sharding past 1 MB/s / 10 RPS per channel. Normalize: scheduled MERGE (default 5 min — the user's cost/freshness knob) with `QUALIFY ROW_NUMBER() OVER (PARTITION BY pk ORDER BY _lb_lsn DESC, _lb_txn_seq DESC)=1`, CASE-on-unchanged-mask, soft/hard delete per config, journal pruned after merge, clustering keys auto-recommended.

### 2.7 Snapshot & resync
Unanimous mechanism: `CREATE_REPLICATION_SLOT ... SNAPSHOT 'export'` (connection held idle), relpages-derived CTID partitions ~500K rows (never COUNT(*)), workers run REPEATABLE READ + SET TRANSACTION SNAPSHOT + COPY (FORMAT binary), per-partition completion in SQLite (mirrored to destination), START_REPLICATION at consistent_point; idempotent sinks absorb boundary overlap. **Default 4 workers** with throttle knob and documented ~8-worker source-network plateau *(ops's primary-safe default; throughput's higher ceilings remain configurable)*. PG target bulk: direct COPY to final tables, drop-indexes guidance. **Per-table resync = shadow table + atomic swap while CDC continues** *(ops, adopted)* — doubles as the slot-invalidation and type-change recovery path.

### 2.8 Schema evolution
Relation-message epoch diff; seal→drain-to-barrier→ALTER→resume. Per-table policy `auto | additive_only | pause`: ADD COLUMN auto (PG ALTER incl. staging table; Snowflake ENABLE_SCHEMA_EVOLUTION + MATCH_BY_COLUMN_NAME / streaming auto-evolution); DROP → keep column, write NULLs, warn; rename/type change → pause with precise remediation command and `resync --table` escape hatch. Row-filter publications handled by construction (upsert on I, tolerant delete). Sequences via `lightbytes cutover` setval(). Pause-pins-WAL is called out as a *source-side* availability risk in alerts.

### 2.9 Operational shell (ops-first, adopted wholesale)
Subcommands `check` (30+ preflights: wal_level, privileges, replica identities — missing RI breaks the source —, publication coverage, max_slot_wal_keep_size advice, sink connectivity, JWT validity, type-map dry run), `run`, `snapshot [--resume]`, `status`, `doctor`, `cutover`. One HTTP listener, default **:7644** (9090 collides with Prometheus itself): `/metrics`, `/healthz`, `/debug/slots`, `/debug/tables`. Error taxonomy (~10 classes) drives logs, metric labels, exit codes. Slot hygiene owned: restart_lsn lag, wal_status, safe_wal_size, invalidation_reason metrics with default alert thresholds and doctor explanations; heartbeat (pg_logical_emit_message or heartbeat table); TEMPORARY slots for dry runs; DROP on teardown; invalidation triggers the re-snapshot state machine, not a stack trace. Defaults are the product: a 20-line config replicates a database.

### 2.10 Explicit conflict register

| # | Contested decision | Winner | Resolution |
|---|---|---|---|
| 1 | Receiver/decoder split | Throughput+Ops | T0 I/O-only; parse fused with pivot on T1 |
| 2 | Feedback ownership | Throughput+Correctness | T0 timer, not a dedicated thread |
| 3 | Pivot thread placement | Throughput+Ops | Fused on T1; split is a config option |
| 4 | Receive block size | Throughput+Ops | 1 MiB (fewer refcounts/syscalls) |
| 5 | Batch seal | Correctness | 4096 rows / 8 MB / 200 ms (L2-resident; 32K too coarse) |
| 6 | Group commit | Correctness | 50K rows / 500 ms |
| 7 | Memory default | Synthesis | 70% cgroup if limited, else min(1 GiB, 25% RAM) |
| 8 | Txn staging | Correctness | Shared 40%-of-budget pool + spill, not per-xid caps |
| 9 | Spill cap | Ops | 10 GiB default |
| 10 | Snapshot workers | Ops | 4 default (primary-safe), throttle, higher allowed |
| 11 | Snowflake ON_ERROR | Correctness | ABORT_STATEMENT default; CONTINUE opt-in + alert (ops) |
| 12 | Snowflake mode | Ops (default) + Correctness (surface) | file default, streaming opt-in, auto in v1.0 |
| 13 | File-mode exactly-once | Correctness | Deterministic filenames + load history + batch-id MERGE guard |
| 14 | LSN tiebreaker | Correctness | `_lb_txn_seq` everywhere |
| 15 | TOAST policy | Correctness | CASE-on-unchanged-mask MERGE; last-image cache deferred |
| 16 | PK dedup placement | Correctness (vs ops) | Sink-apply time, PG sink only; journal gets all rows |
| 17 | NUMA/pinning | Ops default, Throughput opt-in | Off on single socket; ship pinning+NUMA together |
| 18 | Uploaders | Correctness+Ops | 4, curl-multi |
| 19 | Encoder scaling | Throughput | zstd pool (default 2) is the scaling axis |
| 20 | CLI/ops surface | Ops | check/run/snapshot/status/doctor/cutover, taxonomy, :7644 |
| 21 | Resync | Ops | Shadow-table swap; doubles as invalidation recovery |
| 22 | Sub-vectors in batch | Throughput+Correctness | Flat sealed batch, no 2048-row chunking |
| 23 | Two-phase txns | Correctness | Off in v1 (parse tolerated, feature deferred) |
| 24 | Benchmarks | Throughput (honesty) + Ops (positioning) | Publish per-core MB/s + RAM footprint; CI-reproduced; no GB/s headline for CDC |

---

## 3. Phased Roadmap (v0.1 milestone slices)

Sequencing principle (from ops-first): Postgres-sink-first, per-sink feature flags, reliability harness before breadth. Correctness gates (from correctness-first) are exit criteria, not stretch goals.

**M0 — Harness (weeks 0–2).** Repo, static musl builds (x86_64/aarch64) + macOS dev, vendored deps, TOML config, error-taxonomy enum, metrics skeleton, CI with ASan/TSan/UBSan on every test, pgoutput fuzz target scaffold, live-Postgres differential test rig (PG13–17 matrix in containers). Exit: `lightbytes check` runs core source preflights against live PG.

**v0.1 — Pg→Pg CDC core, correct before fast (weeks 2–8).** Slices: (a) T0 receiver + keepalive/feedback timer + idle advance; (b) pgoutput parser (text mode, non-streamed txns), relation cache, fuzz corpus green under ASan; (c) ColumnBatch with 3-state cells + pivot; (d) PG sink: UNLOGGED staging + text COPY + MERGE with unchanged-mask CASE + apply_progress in-txn + restart drop-≤-watermark; (e) per-PK dedup at apply; (f) trickle prepared-statement mode. Exit criteria: kill -9 chaos suite at every stage shows zero loss/zero dupes across 10k restarts; TOAST-unchanged never overwrites; baseline apply benchmark recorded.

**v0.2 — Snapshot + fast path (weeks 8–14).** Exported-snapshot CTID-parallel binary COPY, 4 workers, SQLite partition resume; `binary=true` decode + COPY BINARY encode gated on a per-type round-trip differential suite vs live PG (numeric, timestamps, arrays, bytea) with text fallback kept working forever; `streaming=on` + shared-budget staging + zstd spill + per-subXid abort tests; group commit; PQpipelineSync. Exit: 1 TB Pg→Pg reproduction ≥123 MB/s snapshot, partition-level resume after kill, ≥200K rows/s sustained MERGE apply on 8 vCPU, <2 GB RSS.

**v0.3 — Snowflake file mode (weeks 14–20).** JWT + SQL API v2 + SigV4 multipart; SIMD CSV+zstd encode; deterministic filenames; journal + scheduled QUALIFY-MERGE; ON_ERROR=ABORT; spool-through-disk so Snowflake outages cost disk not RAM. Exit: crash-replay yields zero journal dupes via load history + batch-id guard; 1.5 TB snapshot→Snowflake reproduction; dual-sink min-watermark slot feedback verified.

**v0.4 — Schema evolution + ops shell (weeks 20–26).** Epoch diff barrier, auto ADD COLUMN both sinks, pause policies with remediation text, shadow-swap `resync --table`, full 30+ preflight `check`, `status`/`doctor`, heartbeat, slot-invalidation→re-snapshot state machine, complete Prometheus surface + alert thresholds. Exit: DDL soak test (add/drop/rename/type-change storm) with zero silent corruption; a lost slot recovers hands-free.

**v0.5 — Streaming + scale knobs (weeks 26–32).** Snowpipe Streaming REST + offset tokens + channel sharding; `mode=auto` (bulk catch-up → stream tail); opt-in per-table parallel apply; encoder-pool scaling; io_uring backend; optional Parquet with CI CSV-vs-Parquet re-benchmark. Exit: sub-minute end-to-end lag at 5K TPS; channel crash-recovery via committed-offset fetch.

**v1.0 — Hardening (weeks 32–40).** Managed-PG matrix (RDS/Aurora/CloudSQL/Azure quirks, rds_replication, PG17 failover slots), version-gate tests PG13–17, no-PK modes finalized, NUMA/pinning opt-in, benchmark claims CI-gated and published as reproductions with per-core and per-GB-RAM efficiency, docs including sole-writer MERGE contract and parallel-apply consistency downgrade.

**Deliberately deferred past v1:** hand-rolled wire protocol (saves one memcpy against a 100–300 MB/s ceiling), PK-hash sub-partitioned parallel apply for hot single tables, bounded last-image TOAST cache, two-phase commit decoding, per-sink independent slots (escape hatch for watermark divergence), Parquet-by-default.

**Top carried risks (owned, not resolved):** zero-copy use-after-free (pin protocol + fuzz/ASan is the mitigation, budgeted as first-class engineering); backpressure endgame beyond spill cap is WAL retention on the customer's primary (monitoring on both ends, no free lunch); schema-drift pause is a source-side availability risk; Snowflake high-performance streaming API youth (GA Sep 2025); scope breadth vs a small team — mitigated by the Postgres-sink-first sequencing above.
