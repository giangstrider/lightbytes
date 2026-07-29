# Status and open work

Snapshot of where the project stands, what is proven, and what is not.
Written at the end of the initial build session so the next one can resume
without re-deriving it.

## Verified

Each of these has been run and observed passing, not merely written.

| Area | Evidence |
|---|---|
| Pg→Pg CDC, exactly-once | `run_cdc_rig.sh`: 5 SIGKILLs mid-stream, `md5(source) == md5(target)` after every phase. PG13 and PG17. |
| Unchanged-TOAST preservation | Same rig, and only meaningfully since 2026-07-27: the fixture now uses incompressible filler, so the value really is stored out of line, and the phase asks `test_decoding` whether the walsender reports `unchanged-toast-datum` before trusting itself. Two phases — one plain TOAST-preserving update, one where the value is rewritten and then another column is touched inside a single apply group, which is the case that used to write NULL. The second asserts `rows_applied < rows_in` so it fails rather than passing vacuously if the two updates did not share a group. |
| Parallel snapshot + resume | `run_snapshot_rig.sh`: killed at 42/104 partitions, resumed, identical. `ANALYZE` runs between kill and resume so plan-stability is actively exercised. |
| Snapshot → CDC handoff | Same rig: changes after the consistent point arrive with no gap or duplicate. |
| Schema evolution | `run_ddl_rig.sh`: ADD COLUMN mid-stream, DROP COLUMN leaving destination data intact, ADD/DROP churn — common columns hash identical. |
| Preflights | `run_check_rig.sh`: healthy source passes; missing replica identity exits 12; unreachable source exits 11. |
| Metadata upgrade in place | `run_upgrade_rig.sh`: builds the previous revision from a git ref, replicates with it, then hands the same source, target and slot to the current binary. Asserts the old shape really lacked the new columns (otherwise it skips rather than pretending to test an ALTER that no longer happens), that both columns arrive, that the backfilled text position matches the typed one, that the watermark **advanced** rather than resetting, and that a second start is a no-op. |
| Object-store sink (S3/MinIO) | `run_s3_rig.sh`: the reader contract from `sink/s3.hpp` is **executed**, not asserted — the verifier reads every Parquet object with pyarrow, trusts only rows at or below the progress object's watermark, keeps the greatest `(_LB_LSN, _LB_TXN_SEQ)` per key, drops deletes, resolves `_LB_UNCHANGED` cells from each key's previous surviving version, and compares the reconstruction against the source's own md5. Holds after 4 SIGKILLs. Duplicate absorption is measured rather than hoped for: a journal object is copied to a second key, giving 3315 rows for 2858 identities, and the reconstruction is byte-identical either way. A no-op run publishes no new objects. |
| ClickHouse sink | `run_clickhouse_rig.sh`: every phase verified **twice** — through `FINAL` with unmerged parts, and again after `OPTIMIZE TABLE ... FINAL`. That second check is the whole point: ReplacingMergeTree replaces whole rows, so an unchanged-TOAST placeholder that reached the table reads correctly through `FINAL` and only destroys the real value when a background merge runs. Covers a plain TOAST-preserving update and a rewrite-then-touch inside one apply group (112 rows collapsed to 56), asserts every surviving row still holds its full 6400-char value, that deletes do not survive `FINAL`, and that 4 SIGKILLs plus a redundant run converge rather than duplicate. Verified non-vacuous: treating a placeholder as NULL fails the rig at the first phase. |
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
| The options DESIGN promises | `run_recon_data_rig.sh` phases 29–34. Five flags — `--json-mode`, `--float-digits`, `--char-padding`, `--adopt-schema`, `--resume-from`/`--key-range` — were described in §17 as command-line options and were not reachable from the command line; `--json-mode text` was even named by a runtime error message, so the error told the reader to use a flag that did not exist. They exist now and each has a phase: sharding must **tile** (four ranges summing to 2000, not merely one of the right size), `--json-mode text` must make a `json` column comparable, `--float-digits 2` must round a difference away that `--float-digits 9` keeps, `--emit-repair-sql` must print and change nothing (the destination row count is compared before and after), `recon all` must stop at a blocked schema without running the rows stage, and a composite `(text, bigint)` key must join in key order — which exercises both comparator branches at once, since the text values sort differently under a locale collation than under byte order. |
| The complete diff, not a sample | `run_recon_data_rig.sh` phases 24–28: damage the destination by a known amount (6 updated, 2 deleted, 1 invented), run with `--max-diffs 2`, and require the **file** to hold all nine — because `--max-diffs` bounds what is printed and must never truncate what is written. `--explain` must fill in per-column values for all six differing rows rather than the two that were printed, and changing the batch size must not change the file byte-for-byte. The ndjson form is parsed back by Python. `recon schema` must list only the differing column and state how many it hid; `--all` must list every one and hide nothing. One bug found writing it: `csv_field("")` emitted an unquoted empty field, so NULL and the empty string landed as identical bytes — the distinction §17.4 exists to preserve, lost on the way out. |
| Iceberg, read back and cross-checked against Spark | `run_iceberg_rig.sh` phase 6b, added where the rig has *just* had Spark confirm the table equals the source after five hard kills. recon reads the same table through DuckDB's iceberg extension and must reach the same verdict — two independent readers over one table, which is the only kind of agreement worth anything. It then inserts a row at the source that is never replicated and requires recon to catch it and name the key, so the agreement is not unconditional. The endpoint is resolved from `[sink.iceberg]` with no recon configuration at all. |
| Parquet, and reader agreement | `run_recon_data_rig.sh` phases 21–23, against DuckDB 1.5.5 loaded by `dlopen`: a Parquet file built by the `duckdb` CLI — not by the code under test — must compare identical to the table it came from, one changed value must be caught and named, and, the important one, the **built-in CSV reader and DuckDB's must agree on the same file**, because an answer that depends on which URI scheme was typed is the worst property a reconciliation tool can have. Skips loudly, not silently, when DuckDB is absent. Two bugs found here: DuckDB renders an instant in the machine's local timezone (the canonicaliser refused it rather than converting, which is what surfaced it), and its CSV reader collapses a quoted empty field to NULL by default — 80 phantom differences in 400 rows. |
| CSV against the table it came from | `run_recon_data_rig.sh` phases 13–16: export 2000 rows — embedded commas, quotes and newlines, NULL beside the empty string, decimals with trailing zeros, booleans, an instant — with `\copy … CSV HEADER`, then require the table and its own export to compare **identical**. That is what holds the C++ canonicaliser to the SQL one: two implementations of §17.4 that must agree about every value, checked against each other rather than against themselves. Then one byte is changed in one field and must be caught and named, and a NULL is swapped for an empty string and must also be caught — the distinction Postgres encodes as unquoted-versus-quoted and a naive reader collapses. |
| Aggregate metrics | `run_recon_data_rig.sh` phases 10–12: the built-ins agree on a clean table and the sum diverges when one row is changed, while the row count — genuinely unaffected — stays `ok`, so the report is a diagnosis rather than a wall of red. Custom `[[recon.metric]]` pairs check that `tolerance:10` absorbs a difference of 5 and `tolerance:0.001` does not, which is the property that makes the knob worth having; and that an unordered `GROUP BY` compares equal, because two engines returning groups in different orders is not a difference in the data. |
| Canonical rendering across three engines | `run_recon_canonical_rig.sh`: one hostile fixture — trailing zeros, an integral decimal, negative zero, empty string against NULL, four-byte UTF-8, embedded tab/newline/backslash/quote, a pre-1900 date, a 1970-boundary timestamp, sub-second precision that is and is not zero — loaded into Postgres, MySQL 8.0 and ClickHouse 24.3. Every engine's `md5(row_canon)` must equal every other's **and** equal a rendering computed independently in Python from the same values, using the tool's own SQL via `--print-sql`. Agreeing with ourselves would not be evidence; three engines agreeing wrongly in the same way is exactly what a bug in our SQL generation looks like. Also pins that NFC and NFD are different values (recon compares bytes and does not normalise) and that NULL is not the empty string. Verified non-vacuous: dropping the length prefix fails it at the first phase. |
| Data comparison against a replicated table | `run_recon_data_rig.sh` on **PG13 and PG17**: replicate 2000 rows with the real pipeline, require `recon keys` and `recon rows` to find nothing at page sizes 250 and 10000 — seven page boundaries, where a keyset bug would show as phantom differences — then damage the destination three ways (3 values changed, 2 rows deleted, 1 invented, plus a NULL swapped for an empty string) and require exactly those keys in exactly those categories. `--explain` must print NULL and `''` differently. `--where` must narrow both sides identically, `--recheck` must not forgive a difference that is really there, and re-replicating must return it to clean. Verified non-vacuous by sabotage. |
| JSON parser | Differential against Python's `json` on twelve documents — valid and invalid — so "accepted" and "rejected" both agree with an independent implementation rather than with itself. Verified non-vacuous: loosening the trailing-content rule produced an explicit `ours=1 python=0` disagreement. Plus a deterministic stress pass (4000 random inputs, every truncation of a valid document, ~1600 single-byte mutations) that runs under ASan, and a libFuzzer target with a dictionary in CI. |
| Schema reconciliation (R1) | `run_recon_schema_rig.sh` on **PG13 and PG17**, against live Postgres, MySQL 8.0 *and* ClickHouse 24.3 — every endpoint executed, none merely reasoned about: sixteen phases driving `inspect` and `recon schema` over a table built to hit every verdict in DESIGN §17.3 — narrowing, silent approximation, missing and destination-only columns, incompatible types, a keyless destination, a configured key override, float and JSON comparability, and cross-family Postgres/MySQL and Postgres/ClickHouse (against the exact table shape the ClickHouse sink creates, `_lb_version` and all). Every phase asserts the exit code (0/21/22) as well as the wording, and the clean phase and the drifted phases constrain each other, so neither "always identical" nor "always different" passes. Verified non-vacuous the hard way: the charset rule was deliberately broken and the rig **still passed**, because no phase compared a text key on both sides — the phase that discriminates was added in response, and the sabotage then fails both it and three unit tests. 55 unit tests cover the type matrix itself. |
| **MySQL → Postgres, end to end** | `run_mysql_cdc_rig.sh`: `md5(source) == md5(target)` at all eight phases, after **5 SIGKILLs** and across **154 binlog files** (`max_binlog_size` at its 4096-byte floor, so the log rotates constantly — the only condition under which a position missing its file sequence misbehaves). A second table is written in lockstep and never selected: its rows must not reach the destination *and* its transactions must still be recorded as consumed. Boundary values included: the extremes of TIME's range, DATETIME at 9999-12-31, TIMESTAMP at 2038-01-19, a 60000-character TEXT, `BIGINT UNSIGNED` at its maximum, NULLs and empty strings side by side. The digest is per-column expressions on both sides — MySQL's `group_concat_max_len` defaults to 1024 and truncates **silently**, which reads as a data mismatch — plus a rendering-immune `count`/`sum` second check so a digest cannot agree for the wrong reason. |
| MySQL initial load and the handoff to CDC | `run_mysql_snapshot_rig.sh`: the snapshot runs **with writes flowing throughout** (inserts, updates and deletes every 150 ms), because with a quiet source a gap and an overlap look exactly like correctness. Both lock modes: `FLUSH TABLES WITH READ LOCK` with every worker's `CONSISTENT SNAPSHOT` opened under that same lock, and `--no-lock`, which is *required* to state that its window is doubly delivered. Both chunking paths: integer key ranges and keyset pagination for a `VARCHAR` key. Then every row is updated so that **every value at the destination arrived over CDC**, and the digest must still match — that is what pins the claim the whole snapshot rests on, that a row copied by `SELECT` and the same row decoded from the binlog render identically. Resume is tested against a real interruption, caught by polling for the partial state rather than sleeping (60 partitions done, 123 skipped on resume, 220k rows identical), and the rig fails rather than passing if the snapshot completed before the kill. |
| MySQL per-table `resync` | `run_mysql_resync_rig.sh`: one selected table is damaged on the destination in a range nothing writes again (and the damage is asserted visible first), then resynced **with the pipeline running and writes flowing to both tables**. Afterwards the resynced table matches the source, the other selected table was never disturbed, the same still-running process keeps replicating into the swapped-in table, and — the assertion that exists because this failed once on the Postgres side — the swapped-in table kept its own primary key name with no shadow index left behind. Both lock modes, the `--drop-replaced` path, and three refusals (unqualified name, unselected table, no primary key). The concurrent-resync guard has no MySQL analogue of `DROP_REPLICATION_SLOT fails while in use`, so it is a destination advisory lock — and the rig holds that lock from a separate long-lived session, verifies it is actually held, and requires the second resync to be refused, then verifies the lock was released before continuing. |
| MySQL `check` / `setup-source` / `status` / `doctor`, and the purge path | `run_mysql_purge_rig.sh`, in both the healthy and the history-lost state — the same reason the Postgres invalidation rig exists, since that path was broken on PG16 for as long as no rig ran these verbs. `check` passes on a conforming server and **fails by name, with the fixing statement**, when `binlog_row_metadata` is flipped to MINIMAL at runtime. `setup-source` is required to say it created nothing. `status` must not print Postgres slot vocabulary (`restart_lsn`, `wal_status`) for a binlog, because nothing is reserved on our behalf and that is the most important operational difference. After `PURGE BINARY LOGS` past the watermark: `status` reports PURGED, `doctor` exits **13** with remediation, and `run` refuses while leaving the destination untouched. **Our resume verdict is cross-checked against the server's own `GTID_SUBSET(gtid_purged, applied)`** in both states — the function MySQL itself evaluates when deciding whether a replica may connect — and the rig fails if the fixture did not actually create the state it claims. |
| MySQL row and value decoding | Every value decoded from the binlog compared against **the same value read through a text query** on a live 8.0.46 — MySQL's own rendering is the authority, and the two paths must agree because the snapshot path reads rows with `SELECT` while CDC decodes them from the binlog. **80 cells, 0 mismatches**, covering every signed integer at its boundary (down to -9223372036854775808), the unsigned maxima (18446744073709551615), DECIMAL(12,2) and DECIMAL(20,9) with negatives/zeros/maxima, FLOAT and DOUBLE at 3.4e38 and 1.7976931348623157e308, VARCHAR(300) (two-byte length prefix), CHAR, a 5000-character TEXT, empty strings, DATE at 1000-01-01, DATETIME(3), TIMESTAMP(6), negative TIME(2) and 838:59:59, NULL in every column, and an UPDATE's after-image. Five bugs found this way — see the bug table. Types that are *not* decoded (JSON, GEOMETRY, BIT, ENUM, SET) are refused with a named error rather than guessed. |
| MySQL binlog event parser (structural events) | Streamed from a live **MySQL 8.0.46** and compared against **`SHOW BINLOG EVENTS`** — MySQL's own decoder, exposed through SQL: **399 consecutive events, every position and every event type identical**, across FORMAT_DESCRIPTION, PREVIOUS_GTIDS, GTID, QUERY, TABLE_MAP and WRITE_ROWS. Every CRC32 validated. Column names are extracted from `binlog_row_metadata=FULL`, which is why that setting is required — the alternative is querying `information_schema`, which races the position being decoded. Two bugs found only because real bytes disagreed, both recorded in the bug table. **Row payloads are not decoded yet**: the parser hands them over with the table map resolved, and the type decoders are the next increment. |
| MySQL GTID sets | Checked against **MySQL's own `GTID_SUBSET` and `GTID_SUBTRACT`** on a live server across ten cases — subset, superset, disjoint sources, a gap in the middle, multi-source, and single transactions. Those are the functions the server uses itself to decide whether a replica may connect, so agreeing with them is the claim that matters. `contains_all` is the MySQL analogue of the slot-invalidation check: if `gtid_purged` is not fully contained in what the destination has applied, the binlogs needed to continue are gone. The check also turned up that MySQL renders a multi-source set with a **newline** after the comma, which is why parsing tolerates whitespace and why comparing two renderings byte-for-byte is the wrong test. |
| MySQL connection, against a live server | Handshake, both auth plugins, TLS upgrade and text result sets, verified against **MySQL 8.0.46** in Docker. Negotiated TLSv1.3 with `caching_sha2_password`; NULL and the empty string came back distinct (`NULL` vs `''`), which is the three-state discipline surviving the result-set decoder; a 20 MB value round-tripped, exercising the 16 MiB continuation rule that a payload of exactly 0xFFFFFF triggers. All four auth paths checked: cached fast path over plaintext, the plugin-switch path for a `mysql_native_password` user, a wrong password (clean `source_privilege` error carrying MySQL's own 1045/28000), and — the one that matters — **a fresh `caching_sha2` user over plaintext is refused with an actionable message rather than sending the password in the clear**. RSA key exchange is deliberately not implemented: it would be a second rarely-exercised secret path, and refusing points at the two configurations that are safe. |
| MySQL wire protocol (pure parts) | Framing, length-encoded primitives, handshake parsing and both auth scrambles. The scrambles are checked against the algorithm reimplemented in Python from MySQL's documented definition — `native_password` is `SHA1(pw) XOR SHA1(scramble + SHA1(SHA1(pw)))` while `caching_sha2` puts the scramble *second*, and getting that backwards is a self-consistent error that would only surface as "access denied" against a live server. Also asserted: the client never requests LOCAL INFILE, a TLS handshake response carries no credentials, and a server that omits `kPluginAuth` falls back to `mysql_native_password`. libFuzzer target plus a deterministic ASan stress pass (3000 random inputs, every truncation and mutation of a real greeting). **No live connection yet** — see the gap list. |
| **Control plane (`serve`)** | `run_control_rig.sh`, 13 phases against a live PG17. A pipeline registered over the API replicates real rows (`md5(source) == md5(target)`) at every stage. **SIGKILL the job**: `serve` survives, records `signalled`/signal 9 with *no* exit code invented, and a restarted job resumes with no loss or duplication. **SIGKILL `serve`**: the pipeline keeps running — asserted alive before adoption is claimed, so the phase cannot pass vacuously — and a new `serve` re-adopts it and keeps replicating. An adopted job can still be stopped. A clean stop is honoured by SIGTERM and asserted *not* to have escalated to SIGKILL. The one-`run`-per-pipeline guard refuses by name. A recon job's verdict lands as one of the documented outcomes. `--listen 0.0.0.0` with no token is refused before a socket exists; with a token, `/api/*` is 401 without it and `/healthz` still answers. The dashboard is served from inside the binary and asserted to reference no external resource. |
| Parquet **without DuckDB**, and the two readers agreeing | `run_recon_data_rig.sh` phases 23b–23e. The fixture is written by **pyarrow**, not by the duckdb CLI: duckdb writes SNAPPY, which the built-in reader refuses by name, so a duckdb fixture would silently take the fallback and the phase would test nothing. 2000 rows across **15 row groups** — several on purpose, because a cursor that stopped after the first group would report every later row as missing and a single-group fixture could never catch it — compared against the Postgres table they came from and found identical, then against DuckDB's reader on the same file. Phase 23b asserts `Parquet (` appears and greps for `DuckDB` as a failure, so it cannot pass by having fallen back; 23d damages two cells and requires both named; 23e requires a SNAPPY file to still compare, through the fallback, with the reason printed. |
| Comparing against a live pipeline | `run_recon_data_rig.sh` phases 35–41, and each half constrains the other. With the pipeline stopped, `--at-rest` exits **22** having compared nothing (asserted by requiring no summary in the output). With a live pipeline held across three phases, `--on-lag recheck` waits for the watermark to reach the scan-start position and labels the 200 in-flight rows `transient (replication lag)`; then destination-only damage that the live pipeline cannot repair must survive the same wait and be named **drift**. Without the second phase the feature could label everything transient and still pass the first. A timed `--recheck` on the same damage must print `NOT a watermark wait`, which is what stops the two policies collapsing into one. Both flags refuse two bare URIs (exit 10), and a misspelt `--on-lag` policy is refused rather than ignored. The `REPEATABLE READ` scan must produce byte-identical output to `--no-consistent-scan` on a still table, and must not leak a snapshot — proven by inserting a row after one scan and requiring the next to see it. |
| **The control plane against a MySQL source** | `run_mysql_control_rig.sh`, 11 phases, mysql:8.0 → postgres:17. `serve` supervising a non-Postgres pipeline: rows replicate through a job started over the API, SIGKILL on the job records signal 9 with no invented exit code and the restart resumes from the GTID set, SIGKILL on `serve` leaves the pipeline running and a new `serve` re-adopts it, a clean stop is honoured by SIGTERM. The source-specific assertions are the point: status must NOT contain `restart_lsn`, `wal_status`, `confirmed_flush_lsn`, `slot_exists` or `slot_active` — a binlog reserves nothing on our behalf — and the watermark must not read as a Postgres LSN. |
| The dashboard **in a real browser** | `tools/browser_check.js` under headless Chrome, phase 12b of both control rigs, against the rig's own live `serve`. Layout boxes, no horizontal overflow at 1280px or 420px, custom properties resolving, dark mode producing a genuinely dark background, the tab click switching views, the `.hidden` toggles actually hiding, an Output click filling the log panel, and no request off 127.0.0.1. Three bugs on the first run; see gap 12 below. |
| Control-plane units | 78 cases across the store, the supervisor, the HTTP server and the API. The supervisor's are driven against **real processes** (`/bin/sh`), not mocks — what is under test is the interaction with `waitpid`, pipes and signals, and a fake of those would only confirm the fake. Clean under ASan **and TSan**, which is the one that matters: the supervisor runs a reader thread per job against a shared store while the HTTP thread reads it. |
| Admin HTTP server | Had **no tests at all** before this; now 25, including a request split across two packets with a real pause between them, a body stopped exactly at `Content-Length` (anything past it belongs to the next request, not this one), an over-cap body, headers that never end, a client that connects and says nothing, and the token paths. |
| Snowflake SQL/naming | Unit-tested: journal DDL, deterministic stage file names, COPY INTO, QUALIFY-dedupe MERGE. Now an `ISink`, so it is reachable from `run` — and `read_watermark()` actually parses the response instead of returning its own in-memory value, which was the named anti-pattern: a restart would have resumed from zero and replayed everything. |
| BigQuery and Databricks — the pure halves | Both sinks are split so the line between verified and never-executed is a **file boundary**: `bigquery_sql.cpp` / `databricks_sql.cpp` are pure functions and are unit-tested; `bigquery.cpp` / `databricks.cpp` are HTTP and are not. 19 tests, and each was chosen for a specific failure. The load-job id is asserted **stable across shifted batch boundaries**, which is the whole exactly-once argument — a replay must produce the same id so BigQuery answers 409. The MERGE is asserted to resolve the unchanged-TOAST mask against the target rather than to NULL, and **that check is load-bearing**: writing the cast unconditionally fails 3 checks. Staged names are asserted to sort lexically in position order and to differ when a relation's schema changes. Every request payload is validated by **two parsers** — ours and Python's `json` — so a malformed body cannot pass by agreeing with itself. Databricks' statement poller is asserted to treat an *unrecognised* state as non-terminal, so a new state name in the API makes the pipeline slow rather than wrong. The GCP service-account parser rejects an OAuth client-secret file by name, since that is the wrong-file mistake an operator actually makes. Clean under ASan. |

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

6. **`run_pipeline` is still Lsn-typed, and that blocks MySQL end to end.** The
   `ISource`/`ISink` seam speaks `Position`, but the loop between them still converts
   to `Lsn` at every step: it hands `Position::pg(watermark_lsn)` to `start()` (so a
   MySQL source never receives its GTID set), takes `as_lsn()` of the end position (so
   `catch_up_target` is 0 for MySQL), and computes lag the same way. Worse, the
   Postgres sink's replay guard compares raw `Lsn` values, so a MySQL ordinal written
   into the `pg_lsn` column comes back as a Postgres LSN and silently drops every row
   whose ordinal falls below it — observed: a recorded `0/5FA` (1530) discarded rows at
   binlog offsets 1069 and 2183 as "already applied", and the run reported
   `frames=14217 rows_applied=0` with no error. **Positions of different kinds must
   never be compared, and the metadata row must carry the kind it was written with.**
   Generalising the loop from `Lsn` to `Position` is the remaining Phase 0 debt; it was
   deferred deliberately ("PipelineStats stays PG-shaped in Phase 0") and now has a
   concrete consumer.

7. **The MySQL source decodes changes but is not wired into a pipeline.** Transport,
   handshake, auth, result sets, GTID sets, the binlog stream, structural events, row
   events and the value decoders all work against a live server and are verified
   against MySQL's own output. Still missing: `ISource`, the snapshot handshake, and
   every verb (`check`, `setup-source`, `snapshot`, `status`, `doctor`, `resync`).
   `[source.mysql]` still fails config validation with "not supported yet", which is
   the honest state until a pipeline can actually run.

8. **An object-store pipeline still has no automatic recovery path — but it now
   fails fast rather than mid-outage.** If the source's history is gone (slot
   invalidated, watermark below `restart_lsn`), rebuilding means re-reading every
   source table, and that path COPYs into a Postgres destination. An object store
   is not one, and there is no full-reload path for one at all: `run_snapshot`
   targets `[sink.postgres]` too, so an object-store pipeline has never had an
   initial-load path either — it streams CDC from the slot's consistent point and
   nothing else. Replacing the journal wholesale is therefore a milestone (routing
   the snapshot through `ISink::apply`, plus a generation marker so readers know
   what is superseded), not a fix.

   **What changed (2026-07-29):** the refusal used to come from
   `recover_from_invalidation`, which is reached *only once the slot is already
   gone* — the operator discovered that the policy they had configured could not
   run at the exact moment they were relying on it, mid-outage, with WAL piling up
   on their primary. Now the default follows the sink (`"fail"` for anything but
   Postgres, so no existing config is refused for a choice it did not make), and
   an **explicit** `on_slot_invalidation = "resnapshot"` on such a sink is a
   config error at load — so `check` says it and `run` says it on the first start,
   naming the sink and the remedy. Three unit tests, including that a Postgres
   sink still defaults to `resnapshot`.

   Originally found while trying to force republished objects in the S3 rig by
   rewinding its progress object; the engine correctly reported unrecoverable WAL
   instead, which is why the rig reproduces duplication by copying an object.

9. **The differential cross-checks never ran in CI.** `test_parquet`,
   `test_snowflake` and `test_snowflake_auth` skip themselves when
   `/tmp/lbverify` is absent, and no CI job created it — so pyarrow never read a
   Parquet file back and pyjwt never verified a JWT on any run, on any platform.
   These are the tests that hold the encoders to an independent implementation
   instead of to our own expectations, which makes them the ones least able to
   afford skipping. The `test` job now builds the venv. Creating it locally
   immediately failed `jwt_verifies_against_pyjwt`: its vector pins
   `iat = 1700000000`, and pyjwt enforces `exp` by default, so the token had been
   expired since an hour after it was written. That one was the test being wrong,
   not the JWT — fixed by disabling expiry on the fixed vector and adding a
   freshly minted token that must pass pyjwt's full default validation.

10. ~~The control plane's static build has not been executed.~~ **Resolved.**
    `-DLB_STATIC=ON` in Alpine 3.20 produces an **11.3 MB** stripped aarch64
    binary that `file` reports as statically linked with no dynamic dependencies
    — up from 9.4 MB, which is the SQLite archive (1.98 MB) plus the control
    plane and the embedded dashboard, still far under the < 50 MB target. The
    unit suite runs from that binary, and so does `serve`: `/healthz`, the
    dashboard and `/api/pipelines` all answer from inside the static artifact.
    No vendoring was needed — Alpine ships `libsqlite3.a` via `sqlite-static`,
    the opposite of the assumption that parked `static-musl` for a milestone.
    Two earlier attempts were OOM-killed and two more were *silently vacuous*
    because Docker Desktop mounts an unshared host path as an empty directory
    rather than failing; the build "succeeded" having compiled nothing. If a
    containerised build reports no output and no error, check what the container
    can actually see before believing it.

11. ~~The control rig has been run on PG17 and PG13 but not on 14–16 and not
    against a MySQL source.~~ **Resolved.** CI runs `run_control_rig.sh` across
    PG 13–17, and `run_mysql_control_rig.sh` now exists and passes locally
    (mysql:8.0 → postgres:17), so "serve is source-agnostic" is evidence rather
    than an argument. What only a MySQL source could show, and now does: the API's
    status must speak the SOURCE's vocabulary — the rig fails if `restart_lsn`,
    `wal_status`, `confirmed_flush_lsn`, `slot_exists` or `slot_active` appear for
    a binlog, because a binlog reserves nothing on our behalf and that is the most
    important operational difference there is — and a killed job must resume from
    the GTID set, asserted by requiring the watermark not to look like a Postgres
    LSN (`3298534899845|<uuid>:1-13` is the shape it should have). Eleven phases,
    including both kill directions and the dashboard rendering a MySQL pipeline.

    One bug found writing it: the rig's own digest sorted by the rendered row,
    which puts MySQL's `utf8mb4_0900_ai_ci` against Postgres' collation — 900 rows
    on both sides, identical values, different digests. It reads exactly like a
    replication bug. It orders by the BIGINT key now.

12. **The dashboard's render path is exercised; its appearance is not.**
    It now has two sections — ingestion and reconciliation — as peers, sharing one
    job history, with the recon panel able to name two arbitrary endpoint URIs and
    the ingestion rows showing `source → sink` read from each config.
    `tools/check_dashboard.js` runs the page's own script under node against the
    payloads the rig's live `serve` just produced — so every pipeline and job the
    API returned must actually appear, the chained live-status fetch must reach
    the row, a signalled job must render as a signal rather than an exit code, and
    a recon verdict must survive as itself rather than collapsing into "failed".
    Verified non-vacuous twice: dropping the pipeline name from the row leaves
    valid JS and a page that superficially works, and the check names it; so does
    hardcoding the recon mode list instead of reading `/api/capabilities`, which
    is the exact drift that endpoint exists to prevent. Skipped, not passed, where
    node is absent — which includes CI.

    ~~What is still unverified is everything a browser would show.~~ **Resolved
    (2026-07-29).** `tools/browser_check.js` drives the page in headless Chrome
    over the DevTools protocol — no npm dependency, node's global `WebSocket` is
    enough — against the rig's own live `serve`, as phase 12b of both control
    rigs. It asserts what a DOM check structurally cannot: that every panel has a
    nonzero box, that the page does not scroll horizontally at 1280px or at 420px,
    that `--accent` resolves at all (so the `:root` block applied), that
    `prefers-color-scheme: dark` actually produces a dark background and light
    text, that clicking Reconciliation shows the recon view and hides the
    ingestion one, that the `.hidden` toggles really hide, that clicking Output
    fills the log panel, and that the page requests nothing off 127.0.0.1 — a
    network claim, checked at the network, where the old grep for `src="https://`
    could only see a literal tag. Screenshots are written for a human, and were
    looked at.

    **Three bugs on its first run**, all of which left the DOM exactly as
    `check_dashboard.js` saw it and none of which threw:
    - `.hidden { display: none }` (specificity 0-1-0) lost to
      `label.field { display: grid }` (0-1-1), so **every** `<label class="field
      hidden">` stayed on screen: the Left/Right URI boxes were visible while "a
      pipeline" was selected, and the pipeline picker stayed visible while two
      URIs were being typed. Both toggles ran correctly and neither did anything.
    - `main` is a grid, and a grid item is `min-width: auto`, so it refused to
      shrink below the jobs table's seven columns and pushed the **page** 145px
      wider than a 420px viewport — header, tabs and error banner all scrolled
      away to read a pid. Fixed by `main > * { min-width: 0 }` plus `.scroll-x`
      panels, so the overflow lands on the table that asked for it.
    - a `/favicon.ico` 404 on every single page load, which is noise in the
      operator's log for something that is not wrong. Now an inline `data:` URI,
      so it is not a network request either.

    Each was verified non-vacuous by reverting the fix and watching the check name
    it. The 503 the pass also surfaced was not a page bug: `/api/pipelines/{id}/
    status` answered **500** when the *source* was down, which pages whoever owns
    the control plane for an ordinary database outage. `source_connectivity` and
    `sink_connectivity` now map to **503**.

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

1. ~~Reconciliation: the two things R1–R5 left open.~~ **Both shipped
   (2026-07-29)** — see the table entries below. What remains from that item:
   **whether DuckDB links on musl at all** is still unverified, though it matters
   less now that Parquet no longer needs it. The built-in reader's scope is also
   narrower than DuckDB's on purpose — SNAPPY (parquet-mr's and DuckDB's default),
   dictionary encoding (pyarrow's default for strings) and nested schemas are
   refused by name rather than approximated. On a dynamic build those fall back to
   DuckDB and say why; **on the static binary they are a refusal**, so "the static
   artifact can reconcile Parquet" is true of the files this project writes and of
   uncompressed/zstd PLAIN files, not of every Parquet in the world. Adding SNAPPY
   would widen it most.
2. **A Snowflake rig**, once an account exists. Highest-value single item —
   it converts the largest block of unverified code into verified code.
3. **Recovery hardening the rigs point at.** Two things the invalidation work
   left standing: recovery rebuilds tables one at a time (fine for the sizes it
   is reached for, slow for a large database — the snapshot's worker pool is the
   model), and a resync has no per-partition resume, so an interrupted one starts
   its copy over. Both are bounded, known, and written down rather than fixed
   speculatively.
4. **v0.2 leftovers**: `binary=true` + COPY BINARY, gated on a per-type
   differential round-trip suite (numeric, timestamps, arrays, bytea). Note
   the research finding that binary is *not* faster for narrow integer rows,
   so this wants the per-relation format heuristic (DESIGN §9) alongside it,
   not a blanket switch.
5. **Benchmarks (v1.0)**: reproduce PeerDB's published setups so the per-core
   and per-GB claims in DESIGN §1 are backed by numbers rather than budgets.

The differential round-trip suite in item 4 and the canonicalisation fixture in
R2 want the same hostile value set — negative zero, `10.50`, empty versus NULL,
`CHAR(n)` padding, four-byte UTF-8, `DATETIME(3)`, pre-1900 dates, timestamps on
the 1970 boundary in three zones. Build it once, in `tests/integration/tools/`,
and let both use it.

## Bugs found so far, and by what

Kept as a record of which testing actually pays. Every one came from a rig, or
from writing a rig — never from unit tests, which is the argument for the rigs.

| Bug | Consequence | Found by |
|---|---|---|
| `.hidden` lost a CSS specificity contest | `.hidden { display: none }` is (0,1,0) and `label.field { display: grid }` is (0,1,1), so **every** `<label class="field hidden">` on the dashboard stayed visible. The recon form showed the Left/Right URI boxes while "a pipeline" was selected and kept the pipeline picker while two URIs were being typed — an operator cannot tell which side the comparison will use. Both toggles ran, the class was added, the DOM said "hidden", and nothing threw. | Opening the page in headless Chrome for the first time and reading the screenshot, then measuring `getComputedStyle` to confirm. Invisible to `check_dashboard.js`, whose element stub has a no-op `classList`. |
| The dashboard pushed the page wider than the viewport | `main` is a grid and a grid item is `min-width: auto`, so it would not shrink below the jobs table's seven columns: 145px of horizontal overflow at 420px, which scrolls the header, the tabs and the error banner off-screen to read a pid. The first fix — `overflow-x: auto` on the panels — did nothing, because the grid item never shrank for the panel to overflow inside. | The browser check's overflow assertion, then a DOM walk for every element wider than `clientWidth`, which named `#view-ingestion` rather than the table everyone would have suspected. |
| `/api/pipelines/{id}/status` answered 500 for a down source | An ordinary database outage was reported as an internal error of the control plane, so anyone alerting on `serve`'s 5xx rate pages the wrong team. The question was answered correctly; the answer was "that thing is unreachable". `source_connectivity` and `sink_connectivity` map to **503** now. | The browser check recording the URL of every 4xx/5xx response — the console only says "Failed to load resource: 500", and which resource is the entire question. |
| A MySQL `current_wal_end` was a bare within-file offset | The Postgres path fills that field with an end-of-log position directly comparable to `sink_watermark`; the MySQL path stored `SHOW MASTER STATUS`'s **offset**, while the watermark is the packed ordinal (`file_seq << 40 \| offset`). Nothing compared them yet, so it was silent — and the first consumer that did (`--at-rest`) would have concluded a rotating pipeline was ahead of its own source. Fourth instance of "a position is a number plus the space it lives in"; the packing is now one named `binlog_ordinal()` rather than open-coded in four places. | Reading `status.cpp` before building `--at-rest` on top of it, having been warned by the three previous instances. |
| `can_force_byte_order` never handled `iceberg` | Added in phase G and missing from a switch on `EndpointKind`, so it fell through to `false` and declared a perfectly comparable text key incomparable on an Iceberg endpoint. `-Wall` reported it as `enumeration value 'iceberg' not handled`, and a build-log filter of `grep -E "error"` throws that away — exactly the hazard already written down in CLAUDE.md. | Grepping the build output for `warning:` as well as `error:`, as the note says to. |
| A recheck report claimed "replication lag" on a timer's evidence | The wording predated the watermark wait: `--recheck` sleeps for a guessed number of seconds, and a difference that went away meanwhile says nothing about why — yet the report said "which is replication lag rather than drift", the sentence an operator uses to close an alert. Now the claim is tied to `watermark_confirmed`, and a timed recheck says `NOT a watermark wait`. Reported in the `--json` payload too, since it changes what the other numbers mean. | Writing `--on-lag recheck` and noticing the new, *stronger* code path would have printed the same sentence as the old, weaker one. |
| `serve`'s listening socket was not close-on-exec | Every job it spawned inherited the control socket, so the port stayed bound for as long as any child lived. A `serve` that was killed and restarted could not rebind: `cannot bind 127.0.0.1:7644: Address already in use`, pointing at a process an operator cannot find, while the actual holder is a `lightbytes run` that looks entirely innocent. `SO_REUSEADDR` does not help — the socket is not lingering, it is genuinely still open in the child. | `run_control_rig.sh` phase 5, which kills `serve` and requires a new one to start. Nothing else would have: the port is only contended after a restart *while a job survives*, which is exactly the scenario the adoption path exists for. |
| The supervisor finalised a job only on pipe EOF | A pipe reaches EOF when the *last* writer closes it, and a job's children inherit its stdout — so a grandchild outliving the job holds it open and a dead job is displayed as running for as long as the grandchild lives. Reached by the ordinary stop path: SIGTERM kills the shell, the `sleep` it had already started carries on holding the pipe. Draining is now bounded. | `supervisor_stop_terminates_a_running_job` timing out. The diagnosis needed a probe of the real spawn path — the first two theories (exec optimisation, an unhonoured trap) were both disproved by running them. |
| A test signalled a job the instant it existed | `posix_spawn` returns as soon as the child is created, before a shell asked to install a trap has installed it, so SIGTERM was handled by the *default* disposition. The escalation test "passed" or failed on scheduling and proved an escalation that never happened. Tests now wait for the job to print that it is ready. The same is true of `lightbytes run`, whose handler is installed a few statements into `main()`. | Instrumenting the failing assertion instead of theorising about it: the probe printed `signal=15` where the code under test can only produce 9. |
| `LB_CHECK` in front of an index | The harness records a failure and *continues*, so `LB_CHECK(v.size() == 2)` does not stop the next line reading `v[1]` of an empty vector. A correct test that detected a real bug exited 139 having reported nothing, which reads as a broken harness rather than a caught bug. `LB_REQUIRE` now abandons the case, and the runner flushes each name before running it so a crash names itself. | Deliberately breaking the code a new test covered, to check the test could fail — and getting a segfault instead of a failure. |
| `bigquery_merge_sql` built a vector from `rel.key_indices().begin()` and `.end()` | `key_indices()` returns a fresh vector by value, so the two iterators pointed into *different* temporaries — undefined behaviour that aborted the test binary outright. | Running the new tests: exit 134 mid-test. It would also have been caught by ASan, which the suite now passes. |
| A resync's catch-up used the same MySQL `server_id` as the live pipeline | MySQL evicts an existing dump connection the instant a second claims the same id, so the live pipeline died mid-resync with error 1236. Postgres has no equivalent — its two dumps are distinguished by slot name. The catch-up now uses the configured id with its high bit flipped (not +1, which is the value most likely to belong to a neighbouring pipeline), and error 1236 now carries that explanation instead of only MySQL's server-side wording. | `run_mysql_resync_rig.sh` phase 7, which requires the *same still-running process* to keep replicating after the swap. |
| Every rig's cleanup ran `docker rm -f` without `-v` | The container's anonymous data volume survived each run. 416 volumes / 34.5 GB later, every rig failed at startup with "postgres never became ready" — which reads as a broken pipeline rather than a full host. | A full regression run that failed 8 of 10 rigs at once, with the code untouched. All thirteen cleanup traps now pass `-v`. |
| A MySQL binlog ordinal was written into the `pg_lsn` watermark column | Read back as a Postgres LSN — ordinal 1530 became `0/5FA` — which then satisfied the sink's replay guard for every real ordinal below it. `frames=14217 rows_applied=0`, exit 0, no error. | Running MySQL → Postgres for the first time. The fix generalised the loop, the stats and the sink to `Position`; two tests pin it and 7 checks fail if the old shape is restored. |
| The MySQL position ordinal carried no binlog file sequence | It was a within-file byte offset, so after a rotation offset 100 sorted *below* offset 5000 in the previous file and the replay guard would silently discard live rows. | Noticing `watermark=5850` had no high bits. The CDC rig now runs with `max_binlog_size=4096` and produces 154 files, which is the only way the state occurs. |
| An empty `tables.include` meant "every schema on the server" | Harmless for Postgres, where the publication constrains it. For MySQL it selected `mysql.time_zone` and died decoding an ENUM disguised as a STRING — and would otherwise have replicated the server's own catalogs. | The first MySQL run. Config validation now requires the list; the system schemas are never selectable whatever the patterns say. |
| DDL and filtered-out transactions never recorded their GTID | A Query event that is not BEGIN/COMMIT is an implicit commit, so its GTID leaked into the next transaction's record. The applied set came out as `5:8` with holes, and MySQL resends everything in a hole on **every restart** — with most tables unselected, that is the bulk of the binlog. | Reading the watermark the first end-to-end run printed. The rig now asserts the set is one contiguous range. |
| `recon schema` read Postgres temporal precision as 0 | `logical_type_from_pg` answers precision 0 for every temporal type — correct for the sinks it was written for, which render `timestamp` with no precision. Reconciliation compared that 0 as *zero fractional digits*, so a Postgres microsecond `timestamptz` against a MySQL `TIMESTAMP(3)` reported **widening** when three digits are in fact being dropped. The verdict was inverted, and it looked entirely reasonable. | The first cross-family run of the recon rig: reading the printed table and not believing `widening`. Fixed in the recon endpoint rather than in `pg_types`, whose answer is load-bearing for DDL in three sinks. The rig now greps for `narrowing` on that row. |
| A Thrift container count was unbounded, hanging the Parquet footer parser | `ThriftReader::skip` loops `count` times over a list or map. A boolean inside a container carries no payload in compact Thrift and kStop has none by definition, so a container declaring 10^10 **zero-width** elements spun the loop that many times without reading a byte or ever reaching the end of the buffer. Eight bytes hang the reader that opens every Parquet file this project reads — the S3 sink's own output, an Iceberg table written by another engine, and now recon's Parquet endpoint. | `fuzz_parquet` in CI: `libFuzzer: timeout after 1796 seconds`, with the reproducer printed. It was misread as a slow build twice before anyone read the log. The exact eight bytes are now a unit test, which hangs without the fix. |
| A resync recorded a Postgres LSN over a MySQL watermark | `PostgresSink::apply`'s "nothing in this group is mine" branch — reached almost only during a resync, where the stream carries every published relation and all but one are dropped — recorded `Position::pg(stream_watermark)` regardless of source. On a MySQL resync the kind guard refused it and the catch-up died with `refusing to record a position of kind 1 over one of kind 2`. Third instance of the same root cause: a position is a number *plus the space it lives in*. | CI, on the first run where the build got far enough to reach the MySQL resync rig. It needs the live pipeline to write to *another* table inside the catch-up window, so it fired on a loaded runner and never locally; the rig now forces the condition with a second writer that touches only the unresynced table, and fails without the fix. |
| A Postgres collation name was parsed as a MySQL charset | MySQL names collations `<charset>_<rest>`, so the charset is the prefix. Postgres names *locales* — `en_US.utf8` — and splitting on the underscore yields `en`, which compares unequal to `utf8mb4` and made every ordinary cross-engine text key emit a false "different charsets" warning. Precisely the false positive that gets a reconciliation tool muted (DESIGN §15 risk 7). | A unit test written before the rule, which failed on the first run. The deeper lesson came after: the **rig** did not catch it, and still passed with the rule sabotaged, because no phase compared a text key on both sides. A fixture where only one side is exotic cannot tell a correct rule from one that fires on everything. |
| MySQL `TIME` was mapped to Postgres `time` | It is a signed duration spanning −838:59:59 to 838:59:59, not a time of day; Postgres rejects both the sign and anything past 24 hours, so the boundary rows failed to load. Now `interval`. | The CDC rig's boundary-value phase. |
| The snapshot read fractional-second precision from `NUMERIC_SCALE` | `information_schema` reports NULL there for temporal columns and carries it in `DATETIME_PRECISION`, so every `DATETIME(3)` was copied as whole seconds — `01:02:03.000000` where CDC wrote `01:02:03.456`. The two halves of the pipeline disagreed about the same row. | The snapshot rig's phase that updates every row after the load, so the destination is rewritten entirely by CDC and any rendering difference breaks the digest. |
| Snapshot chunk counts were driven by `information_schema.TABLES.TABLE_ROWS` | It is an InnoDB sampling estimate and reads 0 or a fraction of the truth on a freshly loaded table: 5000 rows collapsed into one partition — no parallelism, and one unbounded result set held in memory. A second attempt that used it only to *widen* the step over a sparse key degenerated the same way, because an underestimate inflates the density factor. Chunking now uses the exact key span alone. | The snapshot rig asserting that it produced several partitions. |
| The keyset-pagination path `SELECT`ed a whole table into memory | Directly against the larger-than-memory north star: a table with a non-integer key had no bound on its result set at all. It now pages with `key > last LIMIT n` (not `OFFSET`, which rescans the skipped rows every page). | Reading the code while fixing the chunking bug above. |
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
| Five value decoders were wrong, each silently | Found by comparing every decoded cell against the server's own text rendering. **DATETIME2** split its 40 bits at the wrong offset (shift 22 and a 21-bit mask instead of 17 and 17), turning `2026-07-28 01:02:03` into `0063-04-09 385:02:03` — a plausible-looking date in the wrong century. **NEWDECIMAL** kept the nine-digit padding of its interior words, so `-12.34` became `-0000000012.34`. **TIME2** read its integer part and fraction independently, but a negative TIME stores the complement of the *whole* value, so the borrow between them was lost and `-12:34:56.78` became `-12:34:57.178`. **FLOAT** was widened to double and printed at double precision, giving `3.3999999521443642e38` where the server says `3.4e38`. And both float types emitted `e+38` where MySQL writes `e38`. | the differential test against text queries — none of these is visible by reading the code, and three produce values that look entirely reasonable |
| Binlog checksums were stripped one event too late | MySQL sends an artificial ROTATE **before** the FORMAT_DESCRIPTION event, so waiting for the format to announce its checksum algorithm leaves the very first event's trailer in place — its file name came out as `binlog.000002` plus four bytes of CRC. Fixed by reading `@@GLOBAL.binlog_checksum` before starting the dump, which is what the algorithm actually depends on. | streaming from a live server and reading the file name |
| The TABLE_MAP table-id width test was inverted | A post-header length of exactly 6 means a *pre-5.1.4* server with a **4-byte** table id; every modern server says 8 and uses **6 bytes**. The condition was the wrong way round, so on any current MySQL the id consumed two bytes too few and every subsequent field — database, table, column count, types — was read from the wrong offset. It failed loudly (`malformed TABLE_MAP header`) only because the misalignment happened to run off the end; a different table shape could have produced plausible garbage. | the same live stream: everything up to TABLE_MAP parsed, and TABLE_MAP did not |
| The CDC rig's unchanged-TOAST fixture was not TOASTed | `repeat('bio-', 600)` is 2400 characters that **compress to 41 bytes** and stay in the main tuple, so the walsender resent the whole value on every UPDATE and no unchanged-TOAST datum was ever produced. Size does not decide TOASTing; compressibility does. The phase's assertion (`bio IS NULL OR length(bio) < 100`) passed trivially, so `CellState::unchanged_toast`, the `_lb_unchanged` mask and the MERGE CASE had **no integration coverage at all** — which is how the bug below survived | asking `test_decoding` what the walsender actually emits, rather than assuming a big string is a TOASTed one. The phase now creates a probe slot and fails unless `unchanged-toast-datum` appears |
| `SigV4Credentials::session_token` was a field nothing read | Declared, documented as "optional (STS)", and never referenced in `sigv4.cpp` or by any caller — so temporary credentials produced a request signed **without** `x-amz-security-token` and sent without it either. Every AWS deployment using an instance role or STS takes that path, and S3 reports it only as a signature mismatch. Never bitten because the sole caller is the unreachable Snowflake sink. `S3Client::sign` fixes the class of bug by owning the URL and the complete header list together, signing exactly the headers it returns — signing in one place and assembling in another is what let a header be signed but not sent. The Snowflake uploader still has its own copy of the signing code and should be pointed at `S3Client` when it becomes an `ISink` in the sink phase. | reading the field while building `S3Client`, then pinning it with a canonical-request assertion |
| Per-PK dedup dropped rows without merging cell state | Collapsing a key to its last row discards rows that carried real values. An unchanged-TOAST cell only means "what the destination already has" if nothing collapsed away changed that column — so INSERT-then-UPDATE in one apply group wrote **NULL** over the value, and rewrite-then-UPDATE left the **stale** one. The NULL case is invariant 3's stated corruption, reached through the dedup path instead of through NULL-collapsing. Worse under load: the drain regime widens the dedup window on purpose, so it is likeliest while a customer's WAL is piling up | repairing the fixture above, which turned the rig's very first phase red. Now `dedup_staged_rows()` carries a per-cell source forward, with nine unit cases all confirmed to fail when the back-fill is disabled |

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

**It has a failing test now** (2026-07-27). Extracting `run_pipeline_loop` so the
source and sink can be injected made the guard observable without a server:
`tests/test_pipeline_loop.cpp` drives the loop with a source that reports held
rows, or an open transaction, and asserts nothing is ever advanced or
acknowledged. Deleting the `buffered_rows() == 0` term from the predicate fails
three checks across two of those cases — verified, not assumed. The same file
pins the other two ordering rules the loop owns: the sink is asked to apply
before the source is told anything, and a sink that cannot advance an idle
watermark is a deferral rather than a fatal error.

## Iceberg sink — verified end to end

Working in the `worktree-iceberg-sink` worktree. 262 unit tests, clean under ASan.

| Layer | Authority | Verified |
|---|---|---|
| Typed Parquet (10 types, field-ids, logical annotations, required columns) | **pyarrow** value-by-value, **and Spark** through both its vectorized reader and parquet-mr, with splits forced | yes |
| Avro writer | **fastavro** | yes |
| Avro reader (carries manifests forward) | round-trip against fastavro | yes |
| Iceberg v2 metadata — table JSON, manifests, manifest lists, snapshots | **pyiceberg** loads and scans a real two-snapshot table | yes |
| Atomic commit (`If-None-Match` CAS) | rig asserts MinIO honours it; the catalog probes and refuses a store that does not | yes |
| Watermark in the snapshot summary — **invariant 2 holding literally on an object store** | rig: slot never leads the table | yes |
| Unchanged-TOAST resolution | 3 negative controls, one catching a 4-check data-loss regression | yes |
| **That the equality deletes actually apply** | **Spark**, on its default settings | **yes** |

All verified. `run_iceberg_rig.sh` reads the table with Spark — the only implementation that
applies equality deletes — and requires `count` and `sum(id)` to equal the source, both after the
update/delete phase and again after hard kills.

Getting there needed one more fix, and it is the most instructive of the six. Iceberg's
**vectorized** reader failed with `bitWidth invalid: 0` while its non-vectorized path read the
table correctly — exactly the sort of half-working that hides a bug rather than reporting one. The
cause was decimals written as variable-length `BYTE_ARRAY`. Parquet permits that, but Iceberg's
vectorized Arrow path only handles `FIXED_LEN_BYTE_ARRAY` and computes a width of 0 for the other,
so it died in `allocateFieldVector` before reading a page. Decimals are now fixed-width,
sign-extended to the width their precision requires, which is also what parquet-mr and Spark
write. The table reads on Spark's **default** settings rather than needing vectorization disabled.

Finding it needed one deliberate isolation step worth recording: reading a data file with Spark
**standalone**, no Iceberg catalog involved, which separated "Spark cannot read our Parquet" from
"Spark cannot read our Iceberg metadata". The Parquet was fine, which localised the fault to the
Iceberg layer and eventually to the decimal encoding.

### Bugs found while building it

| Bug | Consequence | Found by |
|---|---|---|
| `AvroField::field_id` used 0 as "absent", but `manifest_entry.status` **is** field-id 0 | The field was silently omitted and pyiceberg rejected the manifest. The three-states-not-two rule in a new place: absent and zero are different. | pyiceberg refusing to convert the schema |
| `advance_watermark` returned SUCCESS without persisting when no table existed yet | The pipeline advances the slot on the strength of that answer, so the slot moved past a position the table never recorded — and the next start correctly reported that something outside the pipeline had moved its slot. Exactly the anti-pattern `ISink` documents. | The rig's next phase failing to start. **My rig assertion was also wrong** and was hiding it: I asserted "a no-op adds no snapshot", which encoded a wish rather than the contract. It now asserts the slot never leads the table. |
| Metadata named `v00005.metadata.json`; Iceberg's Hadoop catalog resolves `v5.metadata.json` | Invisible to the reference implementation — Spark reported "Metadata file for version 5 is missing" with the file sitting there. The zero-padding was for lexical listing order, which this catalog never does (it uses a version hint plus a forward probe), so it bought nothing and cost interoperability. | Spark |
| A schema reconstructed in `read_watermark` filled the Iceberg fields but not the Parquet specs | Every write after a restart built a ParquetWriter with **zero columns**. pyarrow reported `columns: 0, rows: 10` without complaint; parquet-mr died on it. `schema_` now comes from `schema_for()` and nowhere else, and a column-less footer is refused outright. | Spark, then confirmed by inspecting the file |
| Iceberg fields marked `required` while every Parquet column was written `optional` | The reader builds from Iceberg's schema, expects no definition levels for a required column, and fails with `bitWidth invalid: 0`. The two schemas are now produced in one statement so they cannot drift. | Spark |
| The rig's REST phase created its replication slot AFTER inserting | A slot created after the rows starts from "now" and never replays them, so the phase saw only what a later UPDATE touched — and it looked exactly like the sink dropping history. A **test** bug that mimicked the worst possible product bug, found by reproducing the same sequence by hand and getting the right answer. | Reproducing the phase manually and having Spark read it |
| `RestCatalog::table_location()` was empty on first use | The catalog assigns a table's location, and `ensure_table` created the table without re-reading it — so every data file was recorded as `/data/x.parquet`, with no scheme. Files landed correctly; manifests pointed nowhere. Iceberg only complained when a reader opened one. | Running the REST catalog for the first time and having Spark read through it |
| Decimals written as variable-length `BYTE_ARRAY` | Iceberg's vectorized Arrow reader only handles `FIXED_LEN_BYTE_ARRAY`, computes a width of 0 for the variable form, and dies in `allocateFieldVector` before reading a page — while its non-vectorized path read the same table correctly. Now fixed-width and sign-extended. | Spark, after isolating the Parquet writer from the Iceberg layer by reading a file standalone |

Five of the six were found by an independent reader and none by reading the code. Two were
introduced by my own earlier fix in this same session — which is the argument for re-running the
whole suite after every change rather than only the phase that was failing. That lesson repeated
twice more in the rig itself: its metadata filename and its second, hand-copied Spark invocation
both went stale. The Spark invocation is now a shell function defined once.

### The delete mode is now a required, warned-about choice

`sink.iceberg.delete_mode` selects how an update or a delete is expressed. It cannot be changed
once a table has data, because readers resolve whatever delete files they find — so it is
surfaced rather than defaulted quietly:

* `check` reports it as a **WARN, not a PASS**, even with `--offline`, since offline is exactly
  when someone reviews a config. The warning names the portability limit and says the choice is
  permanent.
* The sink prints a note at every start, because the consequence lands on whoever queries the
  table rather than on whoever configured it.
* `position` and `copy-on-write` are **refused by name with an explanation of what they need**,
  never silently downgraded to `equality`. A silent fallback is what leaves an operator believing
  their table is portable when it is not.

Both unimplemented modes are gated on the same missing component: a Parquet **reader**. Recorded
in `sink/iceberg.hpp` is a shortcut for whoever implements `position` — this sink is the sole
writer of its table, so the per-key cache that already resolves TOAST masks could carry
`(file, position)` too, giving position deletes for warm keys and an equality fallback for cold
ones. That skips the reader for the common case but does not fix portability.

### Also verified since

**MySQL → Iceberg works**, and it is the only object-store sink that does — S3 and ClickHouse
refuse a non-Postgres source by name, because their keys, version column and progress record are
Postgres-LSN-shaped. The Iceberg sink is kind-agnostic by construction: the watermark carries its
kind in the snapshot summary and every comparison is on `ordinal()`. Verified by Spark reading the
table: `90 rows, sum(id)=4095`, identical to MySQL, with the updates applied and the deleted range
gone, and `position-kind: 2` recorded in the snapshot.

**The REST catalog works** and is now a phase of `run_iceberg_rig.sh`, so both commit
implementations are covered by one run. Verified by Spark reading the table *through the same REST
catalog*: `55 rows, sum(id)=1540`, matching the source.

`commit_snapshot` also gained two guards while chasing this, and they are worth keeping whatever
the cause turns out to be next time: a table with a current snapshot whose id is absent from the
catalog's snapshot list, or whose manifest list resolves to nothing, is now a hard error. Carrying
nothing forward does not fail — it commits a snapshot that silently drops every row written before
it, which is indistinguishable from success until somebody queries the table.

Running it found a bug that only the REST path could have: **`RestCatalog::table_location()` was
empty on first use.** The catalog assigns a table's location, so nothing local knows it until the
catalog says so — and `ensure_table` created the table without re-reading. Every data file was
therefore recorded as `/data/x.parquet`, a bare path with no scheme. The files went to the right
place; the manifests pointed nowhere, and Iceberg only complained ("Invalid S3 URI, cannot
determine scheme") when a reader tried to open one. `ensure_table` now re-loads, and the sink
refuses outright if the location is empty rather than composing a path from nothing. The
filesystem catalog was unaffected because it derives its location from the bucket.

**The static musl build is green**, and the size cost of everything added this session is
acceptable:

| | Size |
|---|---|
| Before (documented) | 6.0 MB |
| Now, Release + stripped | **9.4 MB** |
| Target (DESIGN §13) | < 50 MB |

3.4 MB buys two sources (MySQL protocol, binlog decoder, TLS), five sinks, an Avro writer and
reader, and the Iceberg metadata layer. Worth knowing for anyone measuring: an unstripped default
build is 78.9 MB and a Release-unstripped one is 26.5 MB — the documented figure is Release +
stripped, and comparing against anything else is alarming for no reason.

### Interoperability notes for consumers

* Pre-1582 dates need `spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED`. Our writer uses the
  proleptic Gregorian calendar as the Parquet spec requires, but Spark cannot infer that from a
  `created_by` string it does not recognise and refuses by default.
* A Hadoop-catalog reader needs Hadoop FileSystem access to the metadata directory (`s3a://` plus
  hadoop-aws), separately from Iceberg's own S3FileIO which reads data files by their `s3://`
  paths. Our manifests record `s3://`.
* **Equality deletes are less portable than position deletes.** pyiceberg cannot read them at all
  (apache/iceberg#6568). Confirm your query engine before relying on this sink — `check` warns
  about exactly this, and `sink.iceberg.delete_mode` documents the alternatives.

## Readers: Parquet and manifests

Built because the `position` and `copy-on-write` delete modes and the unchanged-TOAST cold-key
case all need the same thing — reading back what we wrote. All three were blocked on it.

### `format::ParquetReader`

Flat schemas, one or more row groups, one or more pages per chunk, PLAIN values, RLE **and**
bit-packed definition levels, uncompressed or zstd. Values come back as text, the same form the
writer takes, so a value read out of a data file can go straight back into one.

Everything outside that is **refused by name at `open()`**, not on first read: dictionary
encoding, data page v2, snappy/gzip/lz4/brotli, nested and repeated columns, MILLIS and NANOS
timestamps, unsigned integers, `INTERVAL`, `UUID`, `FLOAT16`, and decimals stored as
variable-length `BYTE_ARRAY`. The reason each of those is a refusal rather than a best effort is
that every one of them decodes into a *plausible* value: a NANOS timestamp read as micros is a
date in 1970, a `UINT_64` read as signed is a large negative, dictionary indices read as PLAIN
values are arbitrary numbers. This reader's output decides whether real data gets overwritten.

| Verified how | What it proves |
|---|---|
| Round trip through our own typed writer, every type at its edges | The two halves agree — int32/int64 at their exact limits, pre-epoch and year-1000 dates, sub-second timestamps, negative decimals, booleans across a bit-packing byte boundary, NULL beside the empty string |
| **Reading files pyarrow wrote**, uncompressed and zstd | It parses Parquet rather than our own dialect. This is the half that caught a real bug (below) |
| A read → write → read fixed point | The text it returns is re-writable without conversion, which is the whole point of returning text |
| **pyarrow files it must refuse**, one per refusal, asserting the message names the cause | The guards fire against real files, not against my idea of the format |
| A real file with many pages inside one chunk (`data_page_size=256`) | Our writer emits one page per chunk, so nothing else would exercise the page loop |
| A real file with `required` columns | A required column carries no definition-level section; reading four bytes of level length there eats the first value |
| A footer edited to claim one row more than its pages hold | The one integrity guard no real file can trigger |
| 11 negative controls | 10 of 11 fail at least one check when the behaviour is broken; the 11th is documented in the code as unreachable defence in depth |

**The bug the pyarrow half found, and only it could have:** the reader originally read only the
legacy `ConvertedType` annotation. pyarrow annotates a timezone-naive `timestamp('us')` with the
modern `LogicalType` and **no `ConvertedType` at all** — so the column read as a bare `INT64` and
rendered `1785258123456789`. A plausible number, not an error, on a file every other tool reads
correctly. Both annotation systems are now read, with `LogicalType` authoritative as v2 requires
and the by-name refusals applied to both.

Two controls that looked like coverage gaps and were not: swapping two adjacent same-type fields
changes nothing in a positional format, so such a "broken" build passes correctly. A control has
to change the bytes that are read, not the names attached to them.

### `iceberg::parse_manifest`

Reads a manifest back, sharing `manifest_entry_fields()` with the writer rather than restating the
layout — Avro is positional, so two separate descriptions of the same record decode into shifted
values the moment they drift. The nested `data_file` record is walked (it has no length on the
wire), which needed `AvroField::nested` plus two reader-only types: an int array (for
`equality_ids`, which sits mid-record and so cannot be left undecoded) and an empty record (for
`partition`, which is zero bytes — "consumes nothing" has to be stated, not assumed).

Manifests written by other engines declare the optional statistics fields this project omits, so
their records are a different shape and are **refused by name**. This sink is the sole writer of
its table, so that limits reading foreign tables, not our own.

### A latent bug fixed on the way

`AvroReader`'s schema check asked only whether each expected field name appeared **anywhere** in
the file's schema. Every manifest Spark writes declares the statistics fields ours omits, so such
a file passed that check and then decoded positionally — reading `record_count` out of
`column_sizes`. The check is now order- and count-sensitive, and the field-name walk is
depth-aware, because `data_file` is a nested record with its own `name`/`fields` keys and a naive
scan returns the inner names too. Four negative controls, all biting.

### A robustness bug the stress pass found, and how

`ParquetReader` sized its vectors straight from the footer's row count and each page's value
count: `out.reserve(chunk.values)` and `present.assign(num_values, 1)`. Both numbers come out of
the file. The deterministic stress pass did not report a failure — it **hung the entire unit
suite**, because a mutated footer declaring an enormous row count turns into an allocation, and an
out-of-memory abort is not an error a caller can handle.

The cap has to be a constant rather than derived from the file size, and that is the interesting
part: definition levels are RLE-encoded, so a page declaring a billion NULLs is a dozen entirely
legal bytes. There is no byte-count bound to derive. Every reader must therefore refuse a count it
will not honour. Bounds are now checked at footer-parse time, before anything is allocated, and
each page's count is bounded by what the chunk has left. Both are pinned by a named test with a
biting control — the stress pass finding it once is not the same as it staying fixed.

The libFuzzer target (`fuzz/fuzz_parquet.cpp`, with a dictionary) is wired into CI. It compiles
locally but **cannot run on macOS**: Apple's toolchain ships no `libclang_rt.fuzzer`, so the
deterministic stress pass is the only local coverage and CI's clang-19 is where the fuzzer
actually executes. While wiring it up: **`fuzz_avro` had never been in CI at all** — the target
existed in `CMakeLists.txt` and nothing ran it, which is a parked job by another name. Both now
run.

## All three Iceberg delete modes work

`equality`, `position` and `copy-on-write` are implemented and rig-verified. What unblocked the
latter two was **locating a key that is already in the table**: per-file key bounds written into
every manifest entry, so an apply reads only the data files that could hold the keys it is
retiring rather than all of them.

| Mode | Write cost | Read cost | Who can read it |
|---|---|---|---|
| `equality` | cheapest — no read of the table at all | worst — an anti-join per delete file | Spark, Trino, Flink. **not** pyiceberg (apache/iceberg#6568) |
| `position` | reads the files that could hold the retiring keys | cheap — a merge-join on (file, pos) | every Iceberg v2 engine, pyiceberg included |
| `copy-on-write` | worst — retiring one row rewrites its whole file | none, there are no delete files | anything that reads Parquet |

The mode cannot change once a table holds delete files, and a config that would mix kinds is
refused by name with `resync --table` as the remedy. `check` reports the choice as a WARN, never a
PASS, because it is permanent.

**Verified how.** The rig grew two phases, each on its own table:

* `position` — pyiceberg **scans the rows** and agrees with Postgres exactly (count, sum of keys,
  sum of decimal cents) after the load, after updates and deletes, and after a hard kill. Spark
  agrees on its default settings. This is the first Iceberg phase with **two** independent readers:
  pyiceberg refuses equality deletes outright, so its going from "cannot read this" to "agrees with
  the source" is itself the evidence the mode does what it promises. Also asserted: the delete files
  are classified POSITION and carry no `equality_ids`, every data file carries key bounds (so the
  pruning prunes rather than scans), and a mode switch is refused by name.
* `copy-on-write` — **zero delete files**, asserted directly, plus the manifests' live row count
  equal to the source's, a file from the initial load no longer live, and an entry carried forward
  as EXISTING keeping its original sequence number. pyiceberg and Spark both agree, and it survives
  a hard kill mid-rewrite.

### The bug that only an independent reader could find

**The Iceberg spec's manifest-entry status is `0 = EXISTING, 1 = ADDED, 2 = DELETED`.** I had 0 and
2 swapped — which reads naturally and is wrong — so a copy-on-write commit marked the files it was
removing EXISTING and the files it was keeping DELETED. Exactly inverted.

What makes it worth recording is how well it hid. The manifests' own row counts were *correct*,
because `describe_manifest_entries` computed them from the same wrong constants. The rig's manifest
check agreed too, because I had written `if int(e.status) == 0: dead` from the same assumption. Two
checks, both self-consistent, both wrong. The only thing that caught it was comparing the table
against **Postgres**: 460 rows where the source had 277, with rows resurrected from a file that
should have been gone.

The fixes: an `EntryStatus` enum so no literal appears anywhere, and the rig asserting on
pyiceberg's own `ManifestEntryStatus` **names** rather than integers. Note that the negative control
for this is unit-clean — flipping the enum flips the code and its symbolic tests together, so they
stay consistent and pass. Only the rig catches it, which is the whole argument for differentials
against an independent implementation.

### An upgrade hazard the rig could not see

Adding the two bound maps to `data_file` changed the manifest schema, and `AvroReader`'s field check
is order- and count-sensitive by design — so every manifest written by an earlier build of this
branch stopped parsing. Not "lost its bounds": failed outright. And
`check_delete_mode_matches_table` reads manifests on **every apply, in every mode**, so an in-flight
table would have died with a decode error rather than an upgrade message. The rig never saw it
because it creates its tables fresh.

`parse_manifest` now decides which of the two shapes it is looking at from the file's **own declared
schema** rather than by trying one and catching the error — an error string is not a contract. A
manifest with no bounds reads correctly and simply prunes nothing, because "no bound" means
"unknown range", never "empty range".

### A misclassified error found by taking the compiler's warnings seriously

Four warnings were showing only in the ASan build, because the ordinary build had not recompiled
those files — and I had been grepping build output for `error` and discarding warnings, which is how
one of them had gone unread. Three were cosmetic. The fourth was a real operational bug.

`mysql::Conn` took an `ErrorClass` at login, stored it in `cls_`, and **never read it**. The query
path hard-coded `ErrorClass::sink_apply` for any server-side ERR packet. An `ErrorClass` value *is*
the process exit code — `source_connectivity` is 11, `sink_apply` is 17 — and every caller of
`mysql::Conn::connect` is a SOURCE connection. So a MySQL source refusing a `SELECT` exited 17,
telling an operator's script that their **destination** had rejected a batch when their source had
denied a read.

Pinned by a new phase 0 in the MySQL purge rig, and the pin took three attempts, each failing in an
instructive way:

* revoking SELECT and running `snapshot` fails on `FLUSH TABLES WITH READ LOCK` instead — an error
  the snapshot wraps with its own class, so the generic query path is never reached and **the
  assertion passed with the bug still in place**;
* so `--no-lock` to skip the lock, plus INSERT granted so the table stays visible in
  `information_schema` — without it the planner reports a missing table rather than a refused read;
* and restoring the grants must restore *only* SELECT. Revoking the INSERT afterwards took a
  privilege the rig's own workload needs and broke every phase below.

The phase now also asserts the message is **not** the lock error, so it cannot silently drift back
to testing the wrapper. Control: with the hard-coded class restored, the phase fails with
`[sink_apply] MySQL error 1142 ... SELECT command denied` and exit 17.

The other three: `pipeline.cpp` called `make_counters()` and discarded it — the call is load-bearing
(registration is idempotent, and doing it there means `/metrics` exports all eight series at zero
from process start rather than only once the loop is reached, so a scraper can tell "no frames yet"
from "this build has no such metric"), so it is now an explicit `(void)` with that reason written
down. `check.cpp` compared a `std::size_t` against an `int` row count. And `binlog_stream.cpp`
carried an unused `kBinlogDumpNonBlock`, now deleted with the reason it is never sent recorded where
the flags are chosen: NON_BLOCK makes the server hang up when the binlog is exhausted, turning every
caught-up moment into a reconnect and removing the HEARTBEAT events that prove liveness on an idle
server.

Both builds are now warning-free.

### Still not done, deliberately

The unchanged-TOAST cold-key error could now be resolved by reading the stored row back —
`locate_keys` already returns it. That is not wired into the mask chain yet, because it would change
the mask behaviour of `equality`, the mode with the longest verified history. It is the obvious next
increment and is named as such in `src/lb/sink/iceberg.hpp`.
