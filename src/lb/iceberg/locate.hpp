#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lb/error.hpp"
#include "lb/format/parquet.hpp"
#include "lb/iceberg/metadata.hpp"

namespace lb::iceberg {

// Finding a row that is already in the table.
//
// This is the piece both the `position` and `copy-on-write` delete modes are built on, and the
// reason neither could exist before: merge-on-read with equality deletes never has to know where a
// row lives, and every other mode does.
//
// The decisions live here as pure functions and the I/O lives in the sink, deliberately. Which
// files to open, and which row inside one holds a key, are exactly the judgements that fail
// silently — a file wrongly pruned is a row that is never retired, which reads as a delete that
// did not happen rather than as an error. Pure functions can be given the awkward cases directly;
// a rig can only see the outcome.
//
// **The pruning is only as sound as the bounds.** A data file whose manifest entry carries no
// bound for the key column is always a candidate, because "no bound" means "unknown range", not
// "empty range". That degrades to reading everything, which is slow and correct — the opposite
// mistake is fast and loses data.

// Live files of a snapshot, split by what they are. "Live" means the manifest entry's status is
// not DELETED: a snapshot removes a file by writing a DELETED entry rather than by rewriting
// history, so reading a manifest as "the files it lists" resurrects deleted data.
struct LiveFiles {
  std::vector<DataFileMeta> data;
  std::vector<DataFileMeta> position_deletes;
  std::vector<DataFileMeta> equality_deletes;
};

LiveFiles live_files(const std::vector<ManifestEntry>& entries);

// The data files that could contain any of `wanted`, by their key bounds.
//
// `wanted` holds the key values as TEXT, and they are compared with `compare_typed` against the
// bounds decoded for `field_id` — not against the encoded bytes, because a little-endian integer
// bound does not compare bytewise. That distinction is the whole correctness of this function.
//
// A file with no bound for `field_id` is always included.
std::expected<std::vector<DataFileMeta>, Error> candidates_for_keys(
    const std::vector<DataFileMeta>& data, std::int32_t field_id, format::ColumnType type,
    std::int32_t scale, const std::vector<std::string>& wanted);

// Where a key sits inside one data file, and the row it holds there.
struct RowLocation {
  std::string file_path;                          // full URI of the file it was found in
  std::int64_t position = 0;                      // 0-based ordinal within the file
  std::vector<std::optional<std::string>> cells;  // the full row, for mask resolution
  // Further live copies of the same key, in other files. There should never be one: a key living
  // in two live data files means an earlier delete did not land. Recorded rather than ignored
  // because retiring only one copy leaves the other visible — a half-deleted row.
  std::vector<std::pair<std::string, std::int64_t>> also_in;
};

// The canonical encoding of a row's key: each column's value length, a colon, then the value.
//
// Length-prefixed so ("a","bc") and ("ab","c") cannot collide — a plain separator merges two
// distinct keys into one and silently drops a row. **This is the one definition**: the sink's
// collapse and this file's index both call it, because two encoders of one key format is how they
// come to disagree, and a disagreement here means every lookup misses and no row is ever retired.
std::string encode_key(const std::vector<std::string_view>& values);

// Indexes one data file's rows by their key, for the keys in `wanted`.
//
// Only the wanted keys are kept: an index of every key in the file is a memory leak shaped like a
// cache, and the caller always knows which keys it is retiring.
//
// A key appearing twice in one file is an error rather than a last-wins choice. This sink writes
// one row per key per file, so a duplicate means either the file was not written by us or the
// collapse upstream failed — and picking one of the two would delete the wrong row.
std::expected<std::map<std::string, RowLocation>, Error> index_by_key(
    const std::vector<std::vector<std::optional<std::string>>>& rows,
    const std::vector<std::size_t>& key_indices, const std::vector<std::string>& wanted);

// A (file, position) pair already retired by an existing position-delete file, so it is not
// deleted twice. Deleting the same position twice is harmless to a reader, but it grows every
// subsequent delete file by the whole history, which is unbounded.
struct DeletedPosition {
  std::string path;
  std::int64_t position = 0;
  bool operator<(const DeletedPosition& other) const {
    return path != other.path ? path < other.path : position < other.position;
  }
};

// Reads a position-delete file's rows back into pairs. The file has exactly two columns —
// `file_path` and `pos` — with the reserved field ids the spec assigns them.
std::expected<std::vector<DeletedPosition>, Error> parse_position_deletes(
    const std::vector<std::vector<std::optional<std::string>>>& rows);

// The Parquet column layout of a position-delete file. Both columns are required and carry the
// spec's RESERVED field ids, which are not negotiable — a reader looks them up by id, and a file
// using ordinary ids is read as a data file with two odd columns.
std::vector<format::ColumnSpec> position_delete_columns();

// Reserved field ids from the Iceberg spec. Named rather than inlined because they look like
// nonsense constants and someone will otherwise "fix" them.
inline constexpr std::int32_t kFieldIdDeleteFilePath = 2147483546;
inline constexpr std::int32_t kFieldIdDeletePos = 2147483545;

}  // namespace lb::iceberg
