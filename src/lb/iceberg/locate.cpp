#include "lb/iceberg/locate.hpp"

#include <algorithm>
#include <cstdlib>

namespace lb::iceberg {

namespace {

// A bound's value for one field id, if the entry carries one.
const std::string* bound_for(const std::vector<ColumnBound>& bounds, std::int32_t field_id) {
  for (const auto& b : bounds) {
    if (b.field_id == field_id) return &b.value;
  }
  return nullptr;
}

// Whether a key could sit inside a file's [lower, upper] range for one column.
std::expected<bool, Error> key_could_be_in_range(format::ColumnType type, std::int32_t scale,
                                                 const std::string& key,
                                                 const std::string* low_encoded,
                                                 const std::string* high_encoded) {
  // Both absent: unknown range, so the file is a candidate.
  if (low_encoded == nullptr && high_encoded == nullptr) return true;

  // Compared on VALUES, never on the encoded bytes: a little-endian integer bound does not compare
  // bytewise, and two decimals of the same type do not even share a width. So the bound is decoded
  // back to text and ordered with `compare_typed`.
  //
  // A bound that will not decode makes the file a candidate rather than an error. The asymmetry is
  // the point: a false candidate costs one read, a false prune costs a row.
  const auto as_text = [&](const std::string& encoded) -> std::optional<std::string> {
    return decode_bound(type, scale, encoded);
  };
  if (low_encoded != nullptr) {
    const auto low = as_text(*low_encoded);
    if (!low) return true;  // cannot read the bound: read the file rather than skip it
    auto c = compare_typed(type, key, *low);
    if (!c) return std::unexpected(c.error());
    if (*c < 0) return false;
  }
  if (high_encoded != nullptr) {
    const auto high = as_text(*high_encoded);
    if (!high) return true;
    auto c = compare_typed(type, key, *high);
    if (!c) return std::unexpected(c.error());
    if (*c > 0) return false;
  }
  return true;
}

}  // namespace

std::string encode_key(const std::vector<std::string_view>& values) {
  std::string out;
  for (const auto v : values) {
    out += std::to_string(v.size());
    out.push_back(':');
    out.append(v);
  }
  return out;
}

LiveFiles live_files(const std::vector<ManifestEntry>& entries) {
  LiveFiles out;
  for (const auto& e : entries) {
    // DELETED is 2, not 0 — see `EntryStatus`. EXISTING (0) and ADDED (1) are both live, and
    // reading 0 as dead drops every carried-forward file while keeping every removed one.
    if (static_cast<EntryStatus>(e.status) == EntryStatus::deleted) continue;
    switch (e.file.content) {
      case FileContent::data: out.data.push_back(e.file); break;
      case FileContent::position_deletes: out.position_deletes.push_back(e.file); break;
      case FileContent::equality_deletes: out.equality_deletes.push_back(e.file); break;
    }
  }
  return out;
}

std::expected<std::vector<DataFileMeta>, Error> candidates_for_keys(
    const std::vector<DataFileMeta>& data, std::int32_t field_id, format::ColumnType type,
    std::int32_t scale, const std::vector<std::string>& wanted) {
  std::vector<DataFileMeta> out;
  for (const auto& file : data) {
    const auto* low = bound_for(file.lower_bounds, field_id);
    const auto* high = bound_for(file.upper_bounds, field_id);
    bool candidate = false;
    for (const auto& key : wanted) {
      auto in = key_could_be_in_range(type, scale, key, low, high);
      if (!in) return std::unexpected(in.error());
      if (*in) {
        candidate = true;
        break;
      }
    }
    if (candidate) out.push_back(file);
  }
  return out;
}

std::expected<std::map<std::string, RowLocation>, Error> index_by_key(
    const std::vector<std::vector<std::optional<std::string>>>& rows,
    const std::vector<std::size_t>& key_indices, const std::vector<std::string>& wanted) {
  const std::vector<std::string> sorted_wanted = [&] {
    auto copy = wanted;
    std::sort(copy.begin(), copy.end());
    copy.erase(std::unique(copy.begin(), copy.end()), copy.end());
    return copy;
  }();

  std::map<std::string, RowLocation> out;
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& row = rows[i];
    // Encoded by the ONE key encoder, the same call the sink's collapse makes. A NULL in a key
    // column cannot happen — the replica identity forbids it — and if one arrives the row is
    // skipped rather than encoded as if the column were empty, which would match a different key.
    std::vector<std::string_view> parts;
    bool usable = true;
    for (const auto index : key_indices) {
      if (index >= row.size() || !row[index]) {
        usable = false;
        break;
      }
      parts.push_back(*row[index]);
    }
    if (!usable) continue;
    const std::string key = encode_key(parts);
    if (!std::binary_search(sorted_wanted.begin(), sorted_wanted.end(), key)) continue;
    const auto [it, fresh] =
        out.try_emplace(key, RowLocation{.position = static_cast<std::int64_t>(i), .cells = row});
    if (!fresh) {
      return std::unexpected(Error{
          ErrorClass::data_quality,
          "a data file holds key '" + key + "' at both row " + std::to_string(it->second.position) +
              " and row " + std::to_string(i) +
              ". This sink writes one row per key per file, so retiring either one would leave the "
              "other behind; the file was not written by this pipeline, or a collapse upstream "
              "failed"});
    }
  }
  return out;
}

std::expected<std::vector<DeletedPosition>, Error> parse_position_deletes(
    const std::vector<std::vector<std::optional<std::string>>>& rows) {
  std::vector<DeletedPosition> out;
  out.reserve(rows.size());
  for (const auto& row : rows) {
    if (row.size() < 2 || !row[0] || !row[1]) {
      return std::unexpected(Error{ErrorClass::decode,
                                   "a position-delete row is missing its file_path or pos; both "
                                   "are required by the spec, so a NULL there is not a file this "
                                   "reader can act on"});
    }
    out.push_back({.path = *row[0],
                   .position = static_cast<std::int64_t>(std::strtoll(row[1]->c_str(), nullptr,
                                                                      10))});
  }
  return out;
}

std::vector<format::ColumnSpec> position_delete_columns() {
  return {
      {.name = "file_path",
       .type = format::ColumnType::utf8,
       .field_id = kFieldIdDeleteFilePath,
       .required = true},
      {.name = "pos",
       .type = format::ColumnType::int64,
       .field_id = kFieldIdDeletePos,
       .required = true},
  };
}

}  // namespace lb::iceberg
