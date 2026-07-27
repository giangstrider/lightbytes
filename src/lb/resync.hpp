#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"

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
};

struct ResyncStats {
  std::uint64_t rows_copied = 0;
  int rounds = 0;
  Lsn shadow_point;    // consistent point of the resync snapshot
  Lsn swapped_at;      // the live pipeline's watermark when the swap committed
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

// The resync slot's name, derived from the pipeline's so an abandoned one is
// obvious and reclaimable. Postgres caps slot names at 63 characters, so a long
// pipeline slot name is truncated rather than silently rejected by the server.
std::string resync_slot_name(const std::string& pipeline_slot);

}  // namespace lb
