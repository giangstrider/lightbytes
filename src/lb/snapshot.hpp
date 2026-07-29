#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pg/conn.hpp"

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
  // Set by sources whose position is not an LSN. Filling `consistent_point` with a
  // foreign ordinal would print as a WAL position and read back as one.
  std::string consistent_point_text;
};

struct SnapshotOptions {
  // Default 8: the measured plateau. PeerDB's own numbers show near-linear
  // scaling to ~8 workers, then source network saturation.
  int workers = 8;
  std::uint64_t rows_per_partition = 500000;
  bool resume = false;
  bool verbose = false;
  // MySQL only: skip FLUSH TABLES WITH READ LOCK, for managed servers that do not allow
  // it. The position is then taken before the snapshots open, so the window between them
  // is delivered twice rather than lost.
  bool no_lock = false;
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

// Streams one CTID range from source to destination: COPY TO STDOUT piped
// straight into COPY FROM STDIN. Bytes move source -> client -> target without
// ever being parsed into rows — the "do no work" path for bulk load.
//
// `dst_relation` is an already-quoted relation name and need not match the
// source's: a resync copies the same range into a shadow table.
//
// The caller wraps this in a destination transaction together with whatever
// records the partition as done, so rows and progress commit or vanish together.
// Recording completion separately would be a dual write: a crash in the gap
// re-copies the partition and duplicates every row in it.
std::expected<std::uint64_t, Error> copy_partition(pg::Conn& src, pg::Conn& dst,
                                                   const Partition& part,
                                                   const std::string& dst_relation);

}  // namespace lb
