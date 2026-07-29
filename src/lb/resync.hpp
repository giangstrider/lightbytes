#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include <memory>

#include "lb/lsn.hpp"
#include "lb/position.hpp"

namespace lb {

struct ResyncOptions {
  std::string table;  // "schema.table" — required
  int workers = 8;
  std::uint64_t rows_per_partition = 500000;
  bool verbose = false;
  bool dry_run = false;
  // Invariant 6 says we do not destroy user data on our own initiative, so the
  // table being replaced is renamed aside and kept unless this is set.
  bool drop_replaced = false;
  // The catch-up races a running pipeline. Each round is shorter than the last,
  // but on a source busy enough to outrun us this stops instead of spinning.
  int max_rounds = 8;
  // MySQL only, and the same meaning as the snapshot's: skip FLUSH TABLES WITH READ LOCK
  // on a server that will not allow it, at the cost of a window delivered twice rather
  // than once — which the keyed idempotent apply absorbs.
  bool no_lock = false;
};

// The source-side half of a resync: a shadow table already populated at a consistent
// point, plus whatever capture state the catch-up rounds will stream from.
//
// This exists as an owned object because the capture state has a *lifetime*, and it has
// to outlive the copy. A Postgres resync slot pins WAL on the customer's primary from the
// moment it is created until it is dropped — and the catch-up needs it, so it cannot be
// released when the copy finishes. Destroying this releases it.
//
// Everything after the shadow is built — the catch-up rounds, the lock dance, the swap —
// is source-agnostic and lives in `run_resync`.
class ResyncShadow {
 public:
  virtual ~ResyncShadow() = default;
  // Where the shadow's contents are consistent as of, and therefore where its CDC starts.
  virtual Position consistent_point() const = 0;
  virtual std::uint64_t rows_copied() const = 0;
  // The capture the catch-up streams from: a Postgres resync slot, or — for a source with
  // no per-consumer capture state — a name that identifies this resync's progress.
  virtual std::string capture_name() const = 0;
  // The table that was built, inside the namespace passed to `build_shadow`. Named by the
  // source because it embeds a stable per-table id and only the source knows what that is:
  // a relation OID for Postgres, a digest of the qualified name where there is no OID.
  virtual std::string shadow_table() const = 0;
  // Called once the copy is done and before the catch-up rounds, so a source can release
  // anything it only needed for the copy. The Postgres one ends the transaction holding
  // the exported snapshot, which unpins xmin: the rounds below can take a while and there
  // is no reason to block vacuum for them.
  virtual void release_snapshot() {}
};

struct ResyncStats {
  std::uint64_t rows_copied = 0;
  int rounds = 0;
  Position shadow_point;  // consistent point of the resync snapshot
  Position swapped_at;    // the live pipeline's watermark when the swap committed
  bool swapped = false;
  std::string replaced_table;  // where the old table was kept, "" if dropped
};

// Rebuilds one table's destination copy from the source and swaps it in, with
// the pipeline still running (DESIGN §7, §11). Also the recovery path for an
// incompatible type change, and the mechanism the slot-invalidation state
// machine will drive.
//
// The shape of it:
//   1. a resync slot with an exported snapshot — which also pins the WAL the
//      catch-up will need
//   2. parallel CTID copy into a shadow table, consistent with that snapshot
//   3. catch the shadow up from the resync slot, applying ONLY this relation
//   4. swap under a lock that makes the live pipeline's watermark hold still
//
// Step 4 is where the correctness lives. The swap is only safe while the shadow
// is at least as current as the live pipeline: changes the live pipeline has
// already applied to the old table are never re-delivered, so swapping in an
// older shadow would lose them. There is no way to rewind for them either —
// START_REPLICATION clamps start_lsn up to confirmed_flush. So the swap takes
// ACCESS EXCLUSIVE on the live table and then locks the live pipeline's progress
// row, which cannot advance without committing data through that lock; if the
// shadow is still behind, the swap rolls back and another catch-up round runs.
std::expected<ResyncStats, Error> run_resync(const Config& cfg, const ResyncOptions& opts,
                                            const std::atomic<bool>& stop);

// The Postgres source's half of steps 1-2 above: create the resync slot with an exported
// snapshot, build the shadow from the source catalog, and CTID-copy into it pinned to that
// snapshot. Exposed so `PostgresSourceOps` can stay a thin adapter over free functions,
// the same as every other verb.
std::expected<std::unique_ptr<ResyncShadow>, Error> build_postgres_shadow(
    const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
    const std::atomic<bool>& stop);

// Identifier quoting for the destination, shared with the source-side builders so a
// shadow's DDL and the swap that renames it agree on how a name is spelled.
std::string quote_ident(std::string_view name);

// The resync slot's name, derived from the pipeline's so an abandoned one is
// obvious and reclaimable. Postgres caps slot names at 63 characters, so a long
// pipeline slot name is truncated rather than silently rejected by the server.
std::string resync_slot_name(const std::string& pipeline_slot);

}  // namespace lb
