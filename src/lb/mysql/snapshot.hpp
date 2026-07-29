#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/mysql/conn.hpp"
#include "lb/position.hpp"

namespace lb::mysql {

// One unit of snapshot work.
//
// A key range, not a block range: InnoDB clusters the table on its primary key, so a key
// range *is* the physical order and reads sequentially — the same property the Postgres
// side gets from CTID. `low_key`/`high_key` empty means "the whole table, walked in key
// order", which is what a non-integer or composite key gets.
struct SnapshotPartition {
  std::string partition_id;
  std::string schema;
  std::string table;
  std::string low_key;
  std::string high_key;
};

struct SnapshotStats {
  std::size_t partitions_total = 0;
  std::size_t partitions_done = 0;
  std::size_t partitions_skipped = 0;
  std::uint64_t rows_copied = 0;
  std::uint64_t estimated_rows = 0;
  // Where CDC must start: the binlog position and GTID set captured at the instant every
  // worker's snapshot was taken.
  Position consistent_position;
};

struct SnapshotOptions {
  int workers = 8;
  std::uint64_t rows_per_partition = 500000;
  bool resume = false;
  bool verbose = false;
  // Skip FLUSH TABLES WITH READ LOCK, for managed MySQL where it is unavailable. The
  // position is then recorded BEFORE the snapshots open, so the window between them is
  // delivered twice rather than lost — absorbed by the keyed idempotent apply.
  bool no_lock = false;
};

struct TableColumns {
  std::string name;
  std::string data_type;    // information_schema DATA_TYPE, e.g. "bigint"
  std::string column_type;  // full COLUMN_TYPE, e.g. "bigint unsigned"
  bool nullable = true;
  std::int32_t precision = 0;
  std::int32_t scale = 0;
  // Fractional-second digits. NOT `scale`: information_schema reports NUMERIC_SCALE as
  // NULL for temporal columns and carries their precision in DATETIME_PRECISION, so
  // reading the fsp from `scale` silently yields 0 and the snapshot renders every
  // DATETIME(3) as whole seconds while CDC renders it correctly.
  std::int32_t datetime_precision = 0;
  std::int64_t char_length = 0;
  bool is_key = false;
};

std::expected<std::vector<TableColumns>, Error> read_table_columns(Conn& conn,
                                                                  const std::string& schema,
                                                                  const std::string& table);

// The SELECT expression rendering a column as the same text the binlog decoder produces.
// Exposed because it is the claim the whole snapshot rests on: a row copied here and the
// same row arriving over CDC must be byte-identical, or the two halves of the pipeline
// disagree about their own data.
std::string snapshot_expression(const TableColumns& col);

// The destination column type for a MySQL column. Separate from the CDC path's
// LogicalKind mapping only in that it has the full COLUMN_TYPE available, so it can see
// `unsigned` — which changes the answer, because BIGINT UNSIGNED does not fit int8.
std::string destination_type(const TableColumns& col);

std::expected<SnapshotStats, Error> run_snapshot(const Config& cfg, const SnapshotOptions& opts,
                                                const std::atomic<bool>& stop);

}  // namespace lb::mysql
