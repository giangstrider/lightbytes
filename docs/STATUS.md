# Status and open work

Snapshot of where the project stands, what is proven, and what is not.
Written at the end of the initial build session so the next one can resume
without re-deriving it.

## Verified

Each of these has been run and observed passing, not merely written.

| Area | Evidence |
|---|---|
| Pg→Pg CDC, exactly-once | `run_cdc_rig.sh`: 5 SIGKILLs mid-stream, `md5(source) == md5(target)` after every phase. PG13 and PG17. |
| Unchanged-TOAST preservation | Same rig asserts no `bio` value was lost or truncated after TOAST-preserving updates. |
| Parallel snapshot + resume | `run_snapshot_rig.sh`: killed at 42/104 partitions, resumed, identical. `ANALYZE` runs between kill and resume so plan-stability is actively exercised. |
| Snapshot → CDC handoff | Same rig: changes after the consistent point arrive with no gap or duplicate. |
| Schema evolution | `run_ddl_rig.sh`: ADD COLUMN mid-stream, DROP COLUMN leaving destination data intact, ADD/DROP churn — common columns hash identical. |
| Preflights | `run_check_rig.sh`: healthy source passes; missing replica identity exits 12; unreachable source exits 11. |
| Streamed transactions (proto v2) | Source with `logical_decoding_work_mem=64kB`: a 50k-row transaction replicated exactly; a rolled-back 40k-row transaction left zero rows. |
| Parquet writer | pyarrow reads the files back — NULLs, UTF-8, zstd, and the CDC metadata columns with the unchanged-mask. |
| JWT (RS256) | pyjwt validates the signature and reads back the exact claims. |
| SigV4 | Matches AWS's published `get-vanilla` canonical request, string-to-sign, and signature. |
| Snowflake SQL/naming | Unit-tested: journal DDL, deterministic stage file names, COPY INTO, QUALIFY-dedupe MERGE. |

## Not verified — read before trusting

1. **Snowflake HTTP paths have never run against a real account.**
   Endpoint shapes, response parsing, and error handling are unexercised.
   `src/lb/sink/snowflake.hpp` carries the banner. Everything beneath the HTTP
   layer is verified; the transport is not.

2. **Integration rigs have not been re-run since the Snowflake commit
   (`d8c8b22`).** They all passed immediately before it, and that change is
   additive (new `format/`, `net/`, `sink/snowflake*` plus CMake wiring), so
   regressions are unlikely — but unproven. **Re-run them first on the new
   machine.**

3. **`run_snapshot_rig.sh` has never passed on PG13.** Its one attempt died on
   a Docker outage, not on code. PG13 CDC and DDL do pass.

Both (2) and (3) were blocked by the same thing: the development machine ran
out of disk (4 GB free against a 15 GB Docker VM image), so Docker could not
start. CI on GitHub runners is unaffected and covers the full PG 13–17 matrix.

## Next work, in the order I'd take it

1. **Re-run the rigs** (`docs/SETUP.md` §4) and close gaps 2 and 3. Cheap, and
   it re-establishes the baseline before anything is built on top.
2. **Finish v0.4**: heartbeat for idle databases (`pg_logical_emit_message` so
   quiet publications don't pin WAL), shadow-swap `resync --table`, and the
   slot-invalidation → auto-resnapshot state machine. All rig-testable.
3. **A Snowflake rig**, once an account exists. Highest-value single item —
   it converts the largest block of unverified code into verified code.
4. **v0.2 leftovers**: `binary=true` + COPY BINARY, gated on a per-type
   differential round-trip suite (numeric, timestamps, arrays, bytea). Note
   the research finding that binary is *not* faster for narrow integer rows,
   so this wants the per-relation format heuristic (DESIGN §9) alongside it,
   not a blanket switch.
5. **Benchmarks (v1.0)**: reproduce PeerDB's published setups so the per-core
   and per-GB claims in DESIGN §1 are backed by numbers rather than budgets.

## Bugs found so far, and by what

Kept as a record of which testing actually pays. Every one came from an
integration rig; none from unit tests.

| Bug | Consequence | Found by |
|---|---|---|
| Feedback LSN sent as `value+1` | Could push `confirmed_flush` past a record boundary; `START_REPLICATION` clamps up, so data is **skipped** | cdc rig |
| `wal_sender_timeout=0` in the DSN | Suppressed server keepalives; caught-up pipeline hung forever | cdc rig |
| Snapshot ledger on a separate connection from the COPY | Dual write — a kill in the gap re-copied the partition, duplicating rows | snapshot rig |
| Snapshot target DDL omitted the primary key | Nothing structurally prevented the duplication above | snapshot rig |
| Snapshot partitions re-planned from `pg_class` stats | Autovacuum moves those stats; resume produced different ranges than recorded, re-copying completed work | snapshot rig (after being made non-vacuous) |

The last one only failed loudly because the mirrored primary key turned silent
duplication into a constraint violation — worth remembering when weighing
whether a constraint is "just" defensive.
