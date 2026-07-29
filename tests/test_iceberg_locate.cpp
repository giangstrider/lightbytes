#include "lb/iceberg/locate.hpp"

#include <cstdio>
#include <optional>
#include <string>
#include <vector>

#include "lb_test.hpp"

// Locating a row that is already in the table.
//
// This is what the `position` and `copy-on-write` delete modes stand on, and its failure mode is
// the worst kind: a file wrongly pruned is a row that is never retired, which looks like a delete
// that did not happen rather than like an error. Nothing here needs a network or a table, which is
// the point — a rig can only see the outcome, and these are the judgements that go wrong quietly.

namespace {

using lb::format::ColumnType;
using lb::iceberg::ColumnBound;
using lb::iceberg::DataFileMeta;
using lb::iceberg::FileContent;

// A data file whose key column (field id 1) runs from `low` to `high`, as a long.
DataFileMeta long_file(const std::string& path, const char* low, const char* high) {
  DataFileMeta f{.content = FileContent::data, .path = path, .record_count = 1, .file_size = 1};
  auto lo = lb::iceberg::encode_bound(ColumnType::int64, 0, low);
  auto hi = lb::iceberg::encode_bound(ColumnType::int64, 0, high);
  if (lo) f.lower_bounds.push_back(ColumnBound{1, *lo});
  if (hi) f.upper_bounds.push_back(ColumnBound{1, *hi});
  return f;
}

std::vector<std::string> paths_of(const std::vector<DataFileMeta>& files) {
  std::vector<std::string> out;
  for (const auto& f : files) out.push_back(f.path);
  return out;
}

}  // namespace

LB_TEST(candidate_files_are_chosen_by_value_not_by_text) {
  // Bounds pruning has to order keys the way the column does, and the fixture is chosen so a text
  // comparison gets it WRONG in the damaging direction. The file holds keys 1..100 and key 20 is
  // wanted: on text the range is "1".."100", and "20" > "100", so the file is pruned — key 20 is
  // never located and the row is never retired. Silent, and only for keys whose decimal length
  // differs from the bound's.
  const std::vector<DataFileMeta> files = {
      long_file("a.parquet", "1", "100"),
      long_file("b.parquet", "200", "300"),
      long_file("c.parquet", "1000", "2000"),
  };

  auto got = lb::iceberg::candidates_for_keys(files, 1, ColumnType::int64, 0, {"20"});
  LB_CHECK(got.has_value());
  if (got) {
    const std::vector<std::string> want = {"a.parquet"};
    LB_CHECK(paths_of(*got) == want);
  }
  // A key inside two ranges picks both; a key in none picks none.
  auto none = lb::iceberg::candidates_for_keys(files, 1, ColumnType::int64, 0, {"150"});
  LB_CHECK(none.has_value());
  if (none) LB_CHECK(none->empty());

  auto several = lb::iceberg::candidates_for_keys(files, 1, ColumnType::int64, 0,
                                                  {"50", "250", "1500"});
  LB_CHECK(several.has_value());
  if (several) LB_CHECK(several->size() == 3);

  // Boundary values are INSIDE the range. An exclusive comparison here prunes the file holding the
  // first or last key of every file, which is the most common key in an append-ordered table.
  for (const char* edge : {"1", "100"}) {
    auto edges = lb::iceberg::candidates_for_keys(files, 1, ColumnType::int64, 0, {edge});
    LB_CHECK(edges.has_value());
    if (edges) {
      const std::vector<std::string> want = {"a.parquet"};
      LB_CHECK(paths_of(*edges) == want);
    }
  }
}

LB_TEST(a_file_without_bounds_is_always_a_candidate) {
  // "No bound" means "unknown range", never "empty range". A file written before bounds existed,
  // or by another engine that omitted them, must be READ rather than skipped — slow and correct
  // beats fast and missing a row.
  std::vector<DataFileMeta> files = {
      long_file("bounded.parquet", "1", "10"),
      {.content = FileContent::data, .path = "unbounded.parquet", .record_count = 1,
       .file_size = 1},
  };
  auto got = lb::iceberg::candidates_for_keys(files, 1, ColumnType::int64, 0, {"9999"});
  LB_CHECK(got.has_value());
  if (got) {
    const std::vector<std::string> want = {"unbounded.parquet"};
    LB_CHECK(paths_of(*got) == want);
  }
  // Half a bound is also unknown on the missing side.
  std::vector<DataFileMeta> half = {long_file("h.parquet", "1", "10")};
  half[0].upper_bounds.clear();
  auto above = lb::iceberg::candidates_for_keys(half, 1, ColumnType::int64, 0, {"9999"});
  LB_CHECK(above.has_value());
  if (above) LB_CHECK(above->size() == 1);
  auto below = lb::iceberg::candidates_for_keys(half, 1, ColumnType::int64, 0, {"0"});
  LB_CHECK(below.has_value());
  if (below) LB_CHECK(below->empty());
  // A bound for a DIFFERENT column says nothing about this one.
  std::vector<DataFileMeta> other = {long_file("o.parquet", "1", "10")};
  other[0].lower_bounds[0].field_id = 7;
  other[0].upper_bounds[0].field_id = 7;
  auto elsewhere = lb::iceberg::candidates_for_keys(other, 1, ColumnType::int64, 0, {"9999"});
  LB_CHECK(elsewhere.has_value());
  if (elsewhere) LB_CHECK(elsewhere->size() == 1);
}

LB_TEST(candidate_files_prune_strings_by_utf8_bytes) {
  // String bounds order by UTF-8 bytes, which is Iceberg's ordering and NOT the source database's
  // collation. A pruner using a collation would exclude files a reader includes.
  const auto make = [](const std::string& path, const char* low, const char* high) {
    DataFileMeta f{.content = FileContent::data, .path = path, .record_count = 1, .file_size = 1};
    f.lower_bounds.push_back(ColumnBound{1, *lb::iceberg::encode_bound(ColumnType::utf8, 0, low)});
    f.upper_bounds.push_back(ColumnBound{1, *lb::iceberg::encode_bound(ColumnType::utf8, 0, high)});
    return f;
  };
  const std::vector<DataFileMeta> files = {make("lower.parquet", "a", "m"),
                                           make("upper.parquet", "A", "M")};
  // 'B' is 0x42 and 'a' is 0x61, so "B" is in the upper file's range and below the lower file's.
  auto got = lb::iceberg::candidates_for_keys(files, 1, ColumnType::utf8, 0, {"B"});
  LB_CHECK(got.has_value());
  if (got) {
    const std::vector<std::string> want = {"upper.parquet"};
    LB_CHECK(paths_of(*got) == want);
  }
}

LB_TEST(rows_are_indexed_by_key_to_their_position_in_the_file) {
  const std::vector<std::vector<std::optional<std::string>>> rows = {
      {"10", "a"}, {"20", "b"}, {"30", std::nullopt}, {"40", "d"},
  };
  auto got = lb::iceberg::index_by_key(rows, {0}, {lb::iceberg::encode_key({"20"}),
                                                lb::iceberg::encode_key({"40"}),
                                                lb::iceberg::encode_key({"999"})});
  LB_CHECK(got.has_value());
  if (!got) return;
  LB_CHECK(got->size() == 2);  // 999 is not in the file, and that is not an error
  const auto k = [](std::string_view v) { return lb::iceberg::encode_key({v}); };
  LB_CHECK(got->count(k("20")) == 1 && got->at(k("20")).position == 1);
  LB_CHECK(got->at(k("40")).position == 3);
  // The full row comes back too, which is what makes an unchanged-TOAST placeholder resolvable
  // against the table rather than only against this process's memory.
  LB_CHECK(got->at(k("20")).cells.size() == 2);
  if (got->at(k("20")).cells.size() == 2) LB_CHECK(got->at(k("20")).cells[1] == "b");
  // Keys not asked for are not kept: an index of the whole file is a memory leak shaped like a
  // cache.
  LB_CHECK(got->count(k("10")) == 0);
  LB_CHECK(got->count(k("30")) == 0);
}

LB_TEST(a_composite_key_is_indexed_on_all_its_columns) {
  const std::vector<std::vector<std::optional<std::string>>> rows = {
      {"1", "x", "first"}, {"1", "y", "second"}, {"2", "x", "third"},
  };
  const auto key_of = [](std::string_view a, std::string_view b) {
    return lb::iceberg::encode_key({a, b});
  };
  auto got = lb::iceberg::index_by_key(rows, {0, 1}, {key_of("1", "y"), key_of("2", "x")});
  LB_CHECK(got.has_value());
  if (!got) return;
  LB_CHECK(got->size() == 2);
  LB_CHECK(got->count(key_of("1", "y")) == 1);
  if (got->count(key_of("1", "y"))) LB_CHECK(got->at(key_of("1", "y")).position == 1);
  // The first column alone must not match — a key of ("1","x") and one of ("1","y") are different
  // rows, and collapsing them retires the wrong one.
  LB_CHECK(got->count("1") == 0);
  // And the length prefixes are what make that safe: ("1","yz") and ("1y","z") must not collide.
  LB_CHECK(key_of("1", "yz") != key_of("1y", "z"));
}

LB_TEST(a_duplicate_key_in_one_file_is_an_error_not_a_choice) {
  // This sink writes one row per key per file. Two rows for one key means the file did not come
  // from here or a collapse upstream failed — and retiring either one leaves the other behind, so
  // a silent last-wins would half-delete the row.
  const std::vector<std::vector<std::optional<std::string>>> rows = {
      {"7", "old"}, {"8", "other"}, {"7", "new"},
  };
  auto got = lb::iceberg::index_by_key(rows, {0}, {lb::iceberg::encode_key({"7"})});
  LB_CHECK(!got.has_value());
  if (!got) {
    // The message names the ENCODED key, which is what an operator sees in a log; asserting on the
    // raw value would pass only by accident of the encoding being short.
    LB_CHECK(got.error().message.find(lb::iceberg::encode_key({"7"})) != std::string::npos);
    LB_CHECK(got.error().message.find("row 0") != std::string::npos);
    LB_CHECK(got.error().message.find("row 2") != std::string::npos);
  }
  // A duplicate of a key nobody asked about is not this function's business.
  LB_CHECK(lb::iceberg::index_by_key(rows, {0}, {lb::iceberg::encode_key({"8"})})
               .has_value());
}

LB_TEST(live_files_honour_a_deleted_manifest_entry) {
  // A snapshot removes a file by writing a DELETED entry, not by rewriting history. Reading a
  // manifest as "the files it lists" therefore resurrects deleted data — which under
  // copy-on-write means the rows a rewrite removed come back.
  //
  // The statuses are spelled through `EntryStatus` on purpose. The spec's order is 0 = EXISTING,
  // 1 = ADDED, 2 = DELETED, and writing the literals from the intuitive guess (0 = DELETED) put a
  // real inversion into the copy-on-write path: removed files stayed live and kept files vanished.
  using lb::iceberg::EntryStatus;
  using lb::iceberg::ManifestEntry;
  const auto st = [](EntryStatus s) { return static_cast<std::int32_t>(s); };
  const std::vector<ManifestEntry> entries = {
      {.status = st(EntryStatus::added), .sequence_number = 1,
       .file = {.content = FileContent::data, .path = "added.parquet"}},
      {.status = st(EntryStatus::existing), .sequence_number = 1,
       .file = {.content = FileContent::data, .path = "existing.parquet"}},
      {.status = st(EntryStatus::deleted), .sequence_number = 1,
       .file = {.content = FileContent::data, .path = "deleted.parquet"}},
      {.status = st(EntryStatus::added), .sequence_number = 2,
       .file = {.content = FileContent::position_deletes, .path = "pos.parquet"}},
      {.status = st(EntryStatus::added), .sequence_number = 2,
       .file = {.content = FileContent::equality_deletes, .path = "eq.parquet"}},
      {.status = st(EntryStatus::deleted), .sequence_number = 2,
       .file = {.content = FileContent::position_deletes, .path = "gone.parquet"}},
  };
  const auto live = lb::iceberg::live_files(entries);
  // Both ADDED and EXISTING are live; only DELETED is not. The numeric values matter here, which
  // is why this test names them through the enum rather than by their integers.
  const std::vector<std::string> want_data = {"added.parquet", "existing.parquet"};
  LB_CHECK(paths_of(live.data) == want_data);
  const std::vector<std::string> want_pos = {"pos.parquet"};
  LB_CHECK(paths_of(live.position_deletes) == want_pos);
  const std::vector<std::string> want_eq = {"eq.parquet"};
  LB_CHECK(paths_of(live.equality_deletes) == want_eq);
}

LB_TEST(position_delete_columns_carry_the_reserved_field_ids) {
  // These ids are not ours to choose: a reader looks the two columns up by id, and a file using
  // ordinary ids is read as a data file with two odd columns rather than as a delete.
  const auto cols = lb::iceberg::position_delete_columns();
  LB_CHECK(cols.size() == 2);
  if (cols.size() != 2) return;
  LB_CHECK(cols[0].name == "file_path" && cols[0].field_id == 2147483546);
  LB_CHECK(cols[1].name == "pos" && cols[1].field_id == 2147483545);
  // Both required. An optional column here carries definition levels the vectorized reader does
  // not expect, which is the `bitWidth invalid: 0` failure from the typed-writer work.
  LB_CHECK(cols[0].required && cols[1].required);
  LB_CHECK(cols[1].type == ColumnType::int64);
}

LB_TEST(existing_position_deletes_are_read_back_as_pairs) {
  const std::vector<std::vector<std::optional<std::string>>> rows = {
      {"s3://b/data/a.parquet", "0"},
      {"s3://b/data/a.parquet", "7"},
      {"s3://b/data/b.parquet", "3"},
  };
  auto got = lb::iceberg::parse_position_deletes(rows);
  LB_CHECK(got.has_value());
  if (got && got->size() == 3) {
    LB_CHECK((*got)[0].path == "s3://b/data/a.parquet" && (*got)[0].position == 0);
    LB_CHECK((*got)[1].position == 7);
    LB_CHECK((*got)[2].path == "s3://b/data/b.parquet");
  }
  // A NULL in either column is not a delete this reader can act on. Both are required by the spec,
  // so treating a NULL path as "some file" or a NULL pos as row 0 would delete an arbitrary row.
  LB_CHECK(!lb::iceberg::parse_position_deletes({{std::nullopt, "0"}}).has_value());
  LB_CHECK(!lb::iceberg::parse_position_deletes({{"p", std::nullopt}}).has_value());
}
