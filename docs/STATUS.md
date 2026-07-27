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
| Slot-invalidation recovery | `run_invalidation_rig.sh` on **PG 13/14/15/16/17**: `max_slot_wal_keep_size=2MB` plus a pile of WAL and a checkpoint, then the rig waits for *Postgres* to report `wal_status = 'lost'` before proceeding — so it cannot pass against a healthy slot. The changes made while the slot was dead all land: 401 inserts present, 201 deletes genuinely gone, 200 updates applied. Both policies checked (`fail` exits 13 without touching the watermark; `resnapshot` rebuilds), previous copies kept, resync slot not leaked, and a second run is a plain no-op rather than another rebuild. |
| `status` / `doctor` against a live server | Same rig, in both states: exit 0 and a slot report when healthy, exit 13 naming the invalidation when lost, exit 0 again after recovery. This is new coverage — see the PG16 bug in the table below. |
| Per-table resync | `run_resync_rig.sh` on PG13 and PG17: one published table is damaged on the destination in a range nothing writes again (and the damage is asserted visible first), then resynced **with the pipeline running and writes flowing to both tables**. Afterwards the resynced table matches the source, the other published table was never disturbed, the same still-running process keeps replicating into the swapped-in table, the replaced table is kept, and a restart across the swap is clean. `--drop-replaced` drops it; the resync slot does not leak. |
| Idle slot hygiene | `run_heartbeat_rig.sh` on PG13 and PG17: ~114 MB of WAL written to an *unpublished* table while the publication is quiet, and the slot came out of it retaining **824 bytes**. `restart_lsn` and the destination watermark both advanced; 21 heartbeats emitted, 21 round-tripped, 0 failures. Rows written after the idle advance still arrive, including across a SIGKILL — that is what proves the advance does not overshoot the replay guard. `interval = 0` emits nothing. |
| Streamed transactions (proto v2) | Source with `logical_decoding_work_mem=64kB`: a 50k-row transaction replicated exactly; a rolled-back 40k-row transaction left zero rows. |
| Parquet writer | pyarrow reads the files back — NULLs, UTF-8, zstd, and the CDC metadata columns with the unchanged-mask. |
| JWT (RS256) | pyjwt validates the signature and reads back the exact claims. |
| SigV4 | Matches AWS's published `get-vanilla` canonical request, string-to-sign, and signature. |
| pgoutput parser under fuzzing | `fuzz_pgoutput` with **lb_core itself instrumented** (ASan+UBSan+coverage, not just the harness — linking an uninstrumented library would only catch inputs that segfault outright) and a dictionary of message tags, cell kinds and boundary lengths. **14.85M executions over 10 minutes** (24.7k/s) reaching 1,043 new coverage units, with no crash, leak or timeout artifact, and 95 MB peak RSS. CI runs a 120s slice of the same thing on every PR and uploads any reproducer it finds. |
| Single fully static binary | `-DLB_STATIC=ON` in Alpine 3.20 produces a **6.0 MB** binary that `ldd` reports as not dynamic at all, against a < 50 MB target. Verified beyond `--version`: the 92 unit tests run from it, and the check, CDC (3 hard kills), heartbeat and invalidation rigs all pass **against the static binary itself** — a fully static musl binary runs on glibc hosts, so the artifact that ships is the one tested. It also passes live preflights from a `busybox` image containing no libpq, OpenSSL or curl at all. |
| Snowflake SQL/naming | Unit-tested: journal DDL, deterministic stage file names, COPY INTO, QUALIFY-dedupe MERGE. |

## Not verified — read before trusting

1. **Snowflake HTTP paths have never run against a real account.**
   Endpoint shapes, response parsing, and error handling are unexercised.
   `src/lb/sink/snowflake.hpp` carries the banner. Everything beneath the HTTP
   layer is verified; the transport is not.

2. ~~Integration rigs have not been re-run since the Snowflake commit.~~
   **Resolved** — CI re-ran all four rigs across PG 13–17 after that commit
   and they pass.

3. ~~`run_snapshot_rig.sh` has never passed on PG13.~~ **Resolved** — CI's
   `live-check` job runs all four rigs on PG 13/14/15/16/17 and passes.

4. **Two resync paths the rig does not reach.**
   - The **retry loop never ran**: the shadow won on round 1 in every rig run, on
     both versions, so the `max_rounds` path — live pipeline still ahead after a
     catch-up, roll the swap back and go again — has only been reasoned about. It
     needs a source busy enough to outrun a 40k-row copy, which is hard to make
     deterministic in a rig. The rollback it depends on is a plain `ROLLBACK`
     before any DDL, so the failure mode if it is wrong is a failed resync rather
     than a bad swap, but that is an argument about blast radius, not evidence.
   - A **killed resync restarts its copy from zero.** There is deliberately no
     per-partition ledger: it is one table, and the shadow is dropped and rebuilt
     on the next attempt. Fine for the tables this is reached for, wrong for a
     multi-hour one — the snapshot's ledger is the model to copy when that shows
     up.

5. **The heartbeat has only been run on PG13 and PG17 locally**, not on 14/15/16
   — CI covers those. The two claims it was written to settle both held:
   - a transactional `pg_logical_emit_message` does reach the client on PG13,
     where pgoutput has no `messages` option, via the empty transaction around
     it (skipping empty transactions is a PG15 optimisation). 21/21 round trips
     observed on PG13, same as on PG17;
   - persisting the idle end-of-WAL as the destination watermark did not
     overshoot: rows written after the advance arrived, and again across a
     SIGKILL.

Gaps (2) and (3) above are closed by CI. Gap 1 needs an account; gap 5 needs the
CI matrix, which covers the three versions this machine has not run.

### No CI job is parked any more

Both `static-musl` and `fuzz` used to sit behind `workflow_dispatch`, each with a
written-down diagnosis, and both diagnoses were wrong in the same way: they named
a plausible cause without testing it, and the wrong cause is why the attempted
fixes failed. See the bug table. Every job now runs on every PR.

## Next work, in the order I'd take it

**v0.4 is complete** — heartbeat, `resync --table` and slot-invalidation
recovery all shipped and rig-verified. What is next:

1. **A Snowflake rig**, once an account exists. Highest-value single item —
   it converts the largest block of unverified code into verified code.
2. **Recovery hardening the rigs point at.** Two things the invalidation work
   left standing: recovery rebuilds tables one at a time (fine for the sizes it
   is reached for, slow for a large database — the snapshot's worker pool is the
   model), and a resync has no per-partition resume, so an interrupted one starts
   its copy over. Both are bounded, known, and written down rather than fixed
   speculatively.
3. **v0.2 leftovers**: `binary=true` + COPY BINARY, gated on a per-type
   differential round-trip suite (numeric, timestamps, arrays, bytea). Note
   the research finding that binary is *not* faster for narrow integer rows,
   so this wants the per-relation format heuristic (DESIGN §9) alongside it,
   not a blanket switch.
4. **Benchmarks (v1.0)**: reproduce PeerDB's published setups so the per-core
   and per-GB claims in DESIGN §1 are backed by numbers rather than budgets.

## Bugs found so far, and by what

Kept as a record of which testing actually pays. Every one came from a rig, or
from writing a rig — never from unit tests, which is the argument for the rigs.

| Bug | Consequence | Found by |
|---|---|---|
| Feedback LSN sent as `value+1` | Could push `confirmed_flush` past a record boundary; `START_REPLICATION` clamps up, so data is **skipped** | cdc rig |
| `wal_sender_timeout=0` in the DSN | Suppressed server keepalives; caught-up pipeline hung forever | cdc rig |
| Snapshot ledger on a separate connection from the COPY | Dual write — a kill in the gap re-copied the partition, duplicating rows | snapshot rig |
| Snapshot target DDL omitted the primary key | Nothing structurally prevented the duplication above | snapshot rig |
| Snapshot partitions re-planned from `pg_class` stats | Autovacuum moves those stats; resume produced different ranges than recorded, re-copying completed work | snapshot rig (after being made non-vacuous) |
| `fuzz` was parked on a misdiagnosis too | The note said clang-18 cannot see `std::expected` because libstdc++ guards it on `#if __cplusplus > 202002L`. libstdc++ 14 guards it on **`__cpp_concepts >= 202002L`**; `__cplusplus` was already 202302L. clang-18 reports `__cpp_concepts` as 201907L, clang-19 as 202002L — so pointing `--gcc-install-dir` at a newer gcc could never have helped, because the compiler was the problem, not the library it found. clang-19 is in Ubuntu 24.04's own repositories; no external apt repo needed | printing the macros instead of reasoning about them. The job now asserts the macro and instantiates the class, so a toolchain regression fails in one line rather than several hundred template errors |
| `static-musl` was parked on a misdiagnosis | The note said Alpine ships `libpq.so` with no `libpq.a`, so a static binary needed libpq, OpenSSL, curl and zstd **built from source** — and on that basis the headline "single static binary" claim was written off as aspirational for a whole milestone. Alpine ships `libpq.a`, and every other dependency has a static archive too (`libz.a` merely lives in `/lib`). CMake was finding the `.so` first, and one `.so` in the link line makes `-static` fail. The fix is three `set()` calls and pkg-config for the transitive closure; nothing needed vendoring | running the build and reading the actual linker error, instead of the note about it |
| Heartbeat preflight hardcoded a function signature | `has_function_privilege(..., 'pg_logical_emit_message(boolean,text,text)', ...)` — PG17 added a fourth `flush` parameter, so that exact signature does not resolve there and the call raises. The preflight only *warns*, so it shipped quoting a raw server error as its detail instead of checking anything | running the static binary's live preflights; the check rig now fails on any preflight whose detail contains `ERROR:` |
| `status` and `doctor` queried `invalidation_reason` on PG16 | The column is **PG17**; PG16 has `conflicting`. Asking for a column the server lacks errors rather than degrading, so **both commands failed outright on PG16** — every invocation, not an edge case. CI had run PG16 since M0 and never noticed, because no rig ran `status` or `doctor` | reading the version gate while writing recovery, then confirmed against a live PG16 — now covered by the invalidation rig on all five versions |
| Table swap renamed the table but not its indexes | `RENAME TO` leaves index names alone and `SET SCHEMA` drags them along, so the shadow's `rs_<oid>_pkey` ended up on the operator's table and the old `<table>_pkey` moved into the `lightbytes` schema — the **second** resync of a table then failed outright on the duplicate index name | resync rig (step 8 exists to run resync twice) |

The last one only failed loudly because the mirrored primary key turned silent
duplication into a constraint violation — worth remembering when weighing
whether a constraint is "just" defensive.

### One hazard closed without a failing test

The idle-advance path treated "no sealed batch pending and not inside a
transaction" as caught up. The pivot can be in exactly that state while still
holding committed rows in an unsealed batch, so a keepalive arriving in the
~50 ms before the next flush check could push the reported flush position past
rows that existed only in memory. A SIGKILL there loses them, because
`START_REPLICATION` clamps `start_lsn` up to `confirmed_flush`.

This was found by reading the path while extending it, not by a rig, and it has
never been observed firing — the window is narrow and needs a keepalive to land
inside it. It is listed separately from the table above for that reason. The fix
is `Pivot::buffered_rows()`, unit-tested for both the unsealed-batch and
streamed-staging shapes. It mattered enough to fix first because persisting the
same position as the destination watermark turns "the slot rewound too far" into
"the replay guard drops real data".
