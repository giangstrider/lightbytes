#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"

namespace lb {

// One unit of snapshot work: a physical block range of one table.
//
// Ranges come from relpages, never COUNT(*) — counting rows on a TB-scale
// table took PeerDB 7+ hours before they switched to the block heuristic.
// CTID ranges also read the heap in on-disk order, so each worker does
// sequential I/O and needs no index.
struct Partition {
  std::string schema;
  std::string table;
  std::uint32_t start_block = 0;
  std::uint32_t end_block = 0;  // exclusive; 0xFFFFFFFF means "to the end"

  std::string id() const;
};

struct SnapshotPlan {
  std::vector<Partition> partitions;
  std::uint64_t estimated_rows = 0;
};

struct SnapshotStats {
  std::size_t partitions_total = 0;
  std::size_t partitions_done = 0;
  std::size_t partitions_skipped = 0;  // already complete from an earlier run
  std::uint64_t rows_copied = 0;
  Lsn consistent_point;
};

struct SnapshotOptions {
  // Default 8: the measured plateau. PeerDB's own numbers show near-linear
  // scaling to ~8 workers, then source network saturation.
  int workers = 8;
  std::uint64_t rows_per_partition = 500000;
  bool resume = false;
  bool verbose = false;
};

// Runs the parallel initial load. Creates the replication slot with an
// exported snapshot, holds that connection idle, and copies every partition
// through workers pinned to the same snapshot — so the copy is consistent with
// the exact LSN where CDC will start. Completed partitions are recorded in the
// destination, making a killed snapshot resumable per partition rather than
// from zero.
std::expected<SnapshotStats, Error> run_snapshot(const Config& cfg,
                                                 const SnapshotOptions& opts,
                                                 const std::atomic<bool>& stop);

}  // namespace lb
