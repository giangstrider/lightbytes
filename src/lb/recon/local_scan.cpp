#include "lb/recon/local_scan.hpp"

#include <algorithm>
#include <cstddef>
#include <map>

#include "lb/recon/canonical_local.hpp"
#include "lb/recon/spill.hpp"

namespace lb::recon {
namespace {

struct Located {
  std::vector<std::size_t> key_at;
  std::vector<std::size_t> value_at;
};

std::expected<Located, Error> locate(const ScanPlan& plan,
                                     const std::vector<std::string>& column_names) {
  std::map<std::string, std::size_t> at;
  for (std::size_t i = 0; i < column_names.size(); ++i) at[column_names[i]] = i;
  const auto find = [&](const ColumnInfo& c) -> std::expected<std::size_t, Error> {
    const auto it = at.find(c.name);
    if (it == at.end()) {
      return std::unexpected(
          Error{ErrorClass::config, "the file has no column named '" + c.name + "'"});
    }
    return it->second;
  };
  Located out;
  // A keyless plan's key column is synthetic — it stands for the digest — so
  // there is nothing in the file to locate.
  if (!plan.keyless) {
    for (const auto& c : plan.key_columns) {
      auto i = find(c);
      if (!i) return std::unexpected(i.error());
      out.key_at.push_back(*i);
    }
  }
  for (const auto& c : plan.value_columns) {
    auto i = find(c);
    if (!i) return std::unexpected(i.error());
    out.value_at.push_back(*i);
  }
  return out;
}

// Renders one source row into its canonical key and values.
std::expected<void, Error> render(const ScanPlan& plan, const Located& at,
                                  const std::vector<std::optional<std::string>>& row,
                                  std::vector<std::optional<std::string>>& key,
                                  std::vector<std::optional<std::string>>& values) {
  key.clear();
  values.clear();
  for (std::size_t i = 0; i < at.key_at.size(); ++i) {
    auto v = canonical_value(plan.key_columns[i], row[at.key_at[i]], plan.canonical);
    if (!v) return std::unexpected(v.error());
    key.push_back(std::move(*v));
  }
  for (std::size_t i = 0; i < at.value_at.size(); ++i) {
    auto v = canonical_value(plan.value_columns[i], row[at.value_at[i]], plan.canonical);
    if (!v) return std::unexpected(v.error());
    values.push_back(std::move(*v));
  }
  return {};
}

}  // namespace

std::expected<std::unique_ptr<IDigestCursor>, Error> local_sorted_scan(
    const ScanPlan& plan, const std::vector<std::string>& column_names, const RowSource& rows) {
  auto at = locate(plan, column_names);
  if (!at) return std::unexpected(at.error());

  auto spiller = SortedSpiller::create(
      plan.key_columns, plan.spill_budget == 0 ? kDefaultSpillBudget : plan.spill_budget,
      plan.spill_dir);
  if (!spiller) return std::unexpected(spiller.error());

  std::vector<std::optional<std::string>> row, key, values;
  while (true) {
    auto more = rows(row);
    if (!more) return std::unexpected(more.error());
    if (!*more) break;
    if (auto r = render(plan, *at, row, key, values); !r) return std::unexpected(r.error());

    DigestRow d;
    std::vector<std::optional<std::string>> all;
    if (plan.keyless) {
      all = values;
    } else {
      for (const auto& k : key) d.key.push_back(k.value_or(""));
      all = key;
      all.insert(all.end(), values.begin(), values.end());
    }
    if (plan.need_row_digest || plan.keyless) {
      // Byte for byte the same assembly the pushdown side builds. Any difference
      // in what is hashed is a difference in the digest, and the two are compared
      // against each other directly.
      d.row_digest = md5_hex_local(concat_canonical_local(all));
    }
    if (plan.keyless) d.key.push_back(d.row_digest);
    if (auto r = (*spiller)->add(std::move(d)); !r) return std::unexpected(r.error());
  }
  return (*spiller)->finish();
}

std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> local_fetch(
    const ScanPlan& plan, const std::vector<std::string>& column_names, const RowSource& rows,
    const std::vector<std::vector<std::string>>& keys) {
  auto at = locate(plan, column_names);
  if (!at) return std::unexpected(at.error());

  std::vector<std::vector<std::optional<std::string>>> out;
  std::vector<std::optional<std::string>> row, key, values;
  while (true) {
    auto more = rows(row);
    if (!more) return std::unexpected(more.error());
    if (!*more) break;
    if (auto r = render(plan, *at, row, key, values); !r) return std::unexpected(r.error());

    std::vector<std::string> flat;
    for (const auto& k : key) flat.push_back(k.value_or(""));
    if (std::find(keys.begin(), keys.end(), flat) == keys.end()) continue;
    std::vector<std::optional<std::string>> emitted = key;
    emitted.insert(emitted.end(), values.begin(), values.end());
    out.push_back(std::move(emitted));
  }
  return out;
}

}  // namespace lb::recon
