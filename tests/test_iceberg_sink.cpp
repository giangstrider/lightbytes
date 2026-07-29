// The Iceberg sink's collapse-and-resolve step.
//
// This is where the data-loss risk lives. Merge-on-read replaces whole rows, so a placeholder
// cell that reaches a data file overwrites a real value — the same trap as the ClickHouse sink,
// but with a weaker resolution chain available: there is no query engine to ask for the previous
// value, so an unresolvable placeholder must REFUSE rather than guess.
//
// Every test here is about one of three things: that the last version of a key wins, that a
// placeholder is resolved from a real source or else refuses, and that an equality delete is
// emitted exactly when the key had a prior version.

#include <deque>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "lb/check.hpp"
#include "lb/sink/iceberg.hpp"
#include "lb_test.hpp"

namespace {

using lb::CellState;
using lb::Op;
using lb::sink::collapse_for_iceberg;
using lb::sink::IcebergRow;

lb::RelationInfo users() {
  lb::RelationDescriptor r;
  r.rel_id = 16600;
  r.ns = "public";
  r.name = "users";
  r.replident = 'd';
  r.columns.push_back({.name = "id", .logical = {lb::LogicalKind::int64, 0, 0}, .is_key = true});
  r.columns.push_back({.name = "name", .logical = {lb::LogicalKind::string, 0, 0}});
  r.columns.push_back({.name = "bio", .logical = {lb::LogicalKind::string, 0, 0}});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16600);
}

// A batch builder that can emit any of the three cell states, which is the point.
class Builder {
 public:
  explicit Builder(const lb::RelationInfo& rel) : batch_(rel, 1) {}

  // `cells` uses: a string for a value, nullopt for NULL, and the sentinel "\x01MASK" for an
  // unchanged-TOAST placeholder.
  Builder& row(Op op, std::uint64_t lsn, std::uint32_t seq,
               std::vector<std::optional<std::string>> cells) {
    storage_.push_back(std::move(cells));
    auto& owned = storage_.back();
    std::vector<lb::Cell> out;
    for (auto& c : owned) {
      if (!c) {
        out.push_back({.kind = lb::CellKind::null});
      } else if (*c == "\x01MASK") {
        out.push_back({.kind = lb::CellKind::unchanged_toast});
      } else {
        out.push_back({.kind = lb::CellKind::text,
                       .data = std::span<const std::byte>(
                           reinterpret_cast<const std::byte*>(c->data()), c->size())});
      }
    }
    batch_.append(op, lb::Lsn{lsn}, seq, 0, out);
    return *this;
  }

  const lb::ColumnBatch& seal() {
    batch_.seal();
    return batch_;
  }

 private:
  lb::ColumnBatch batch_;
  std::deque<std::vector<std::optional<std::string>>> storage_;
};

const IcebergRow* find_key(const std::vector<IcebergRow>& rows, const std::string& id) {
  for (const auto& r : rows) {
    if (!r.key_values.empty() && r.key_values.front() == id) return &r;
  }
  return nullptr;
}

}  // namespace

LB_TEST(iceberg_collapse_keeps_the_last_version_of_a_key) {
  const auto rel = users();
  Builder b(rel);
  b.row(Op::insert, 100, 0, {"1", "ann", "first"})
      .row(Op::update, 200, 0, {"1", "ann2", "second"})
      .row(Op::insert, 100, 0, {"2", "bob", "b"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, {});
  LB_CHECK(rows.size() == 2);
  const auto* one = find_key(rows, "1");
  LB_CHECK(one != nullptr);
  if (one != nullptr) {
    LB_CHECK(one->cells[1].value_or("") == "ann2");
    LB_CHECK(one->cells[2].value_or("") == "second");
    // Updated, so its previous version must be retired by an equality delete.
    LB_CHECK(one->needs_delete);
    LB_CHECK(one->unresolved.empty());
  }
  const auto* two = find_key(rows, "2");
  // A key that is new in this batch needs no delete — emitting one would double the file count
  // on an insert-only workload for nothing.
  LB_CHECK(two != nullptr && !two->needs_delete);
}

LB_TEST(iceberg_collapse_resolves_a_mask_from_a_superseded_row_in_the_same_batch) {
  // The case that matters most: an INSERT carrying the real value, then an UPDATE that touches
  // another column and leaves `bio` masked. Keep-last alone would discard the row holding the
  // value and write a placeholder — the exact data loss this exists to prevent.
  const auto rel = users();
  Builder b(rel);
  b.row(Op::insert, 100, 0, {"1", "ann", "the real bio"})
      .row(Op::update, 200, 0, {"1", "renamed", "\x01MASK"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, {});
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) {
    LB_CHECK(rows[0].cells[1].value_or("") == "renamed");
    LB_CHECK(rows[0].cells[2].value_or("") == "the real bio");
    LB_CHECK(rows[0].unresolved.empty());
  }
}

LB_TEST(iceberg_collapse_resolves_a_mask_from_the_cross_batch_cache) {
  // A row updated in a later batch than the one that carried its value. The cache is what makes
  // this resolvable without a query engine.
  const auto rel = users();
  std::map<std::string, std::vector<std::optional<std::string>>> cache;
  cache["1:1"] = {std::string("1"), std::string("ann"), std::string("cached bio")};

  Builder b(rel);
  b.row(Op::update, 300, 0, {"1", "later", "\x01MASK"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, cache);
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) {
    LB_CHECK(rows[0].cells[2].value_or("") == "cached bio");
    LB_CHECK(rows[0].unresolved.empty());
    // Known to the cache, so it had a prior version and needs a delete.
    LB_CHECK(rows[0].needs_delete);
  }
}

LB_TEST(iceberg_collapse_refuses_a_mask_it_cannot_resolve) {
  // No prior version anywhere. Writing NULL here would destroy the stored value, so the row is
  // marked unresolved and the sink's apply refuses — loudly, rather than silently.
  const auto rel = users();
  Builder b(rel);
  b.row(Op::update, 300, 0, {"9", "cold", "\x01MASK"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, {});
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) {
    LB_CHECK(rows[0].unresolved.size() == 1);
    // Column 2 is `bio`.
    if (!rows[0].unresolved.empty()) LB_CHECK(rows[0].unresolved[0] == 2);
  }
}

LB_TEST(iceberg_collapse_does_not_resolve_a_mask_from_a_previous_null) {
  // A placeholder cannot refer to a NULL — nothing is stored out of line for one — so a prior
  // version that was NULL here does not resolve it. Treating NULL as an answer would be the
  // two-states-instead-of-three collapse in a new place.
  const auto rel = users();
  std::map<std::string, std::vector<std::optional<std::string>>> cache;
  cache["1:1"] = {std::string("1"), std::string("ann"), std::nullopt};

  Builder b(rel);
  b.row(Op::update, 300, 0, {"1", "later", "\x01MASK"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, cache);
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) LB_CHECK(rows[0].unresolved.size() == 1);
}

LB_TEST(iceberg_collapse_marks_a_delete_and_keeps_its_key) {
  const auto rel = users();
  Builder b(rel);
  b.row(Op::insert, 100, 0, {"1", "ann", "x"}).row(Op::del, 200, 0, {"1", "ann", "x"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, {});
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) {
    LB_CHECK(rows[0].deleted);
    // The key must survive collapsing, because the equality-delete file is written from it.
    LB_CHECK(rows[0].key_values.size() == 1 && rows[0].key_values[0] == "1");
  }
}

LB_TEST(iceberg_collapse_orders_by_position_then_txn_seq) {
  // Two changes to one key at the SAME position, distinguished only by txn_seq. Ordering on
  // position alone makes the survivor arbitrary — and which one survives is the row that ends
  // up in the table.
  const auto rel = users();
  Builder b(rel);
  b.row(Op::update, 500, 0, {"1", "first", "a"}).row(Op::update, 500, 1, {"1", "second", "b"});
  const auto& batch = b.seal();

  const auto rows = collapse_for_iceberg(rel, {&batch}, {});
  LB_CHECK(rows.size() == 1);
  if (!rows.empty()) LB_CHECK(rows[0].cells[1].value_or("") == "second");
}

// The delete-mode option.
//
// The point of these is not that the strings parse. It is that an unimplemented mode is refused
// **by name**, with an explanation, rather than quietly falling back to equality deletes — which
// would leave an operator believing their table is portable when it is not, and they would find
// out from whoever tries to query it.

LB_TEST(iceberg_delete_mode_reports_what_each_mode_costs) {
  const auto eq = lb::iceberg_delete_mode_support("equality");
  LB_CHECK(eq.known && eq.implemented);
  // The note has to name the portability limit, because that is the trade an operator is making
  // and it is not visible from the mode's name.
  LB_CHECK(eq.note.find("pyiceberg cannot read") != std::string::npos);

  // `position` is implemented, and its note has to name what it costs — the trade is the reverse
  // of equality's: cheap and portable to read, expensive to write.
  const auto pos = lb::iceberg_delete_mode_support("position");
  LB_CHECK(pos.known && pos.implemented);
  LB_CHECK(pos.note.find("reads the data files") != std::string::npos);
  LB_CHECK(pos.note.find("cannot be changed") != std::string::npos);

  // `copy-on-write` too, and its note has to name the cost that makes it the wrong default: the
  // write amplification is per FILE, not per row, which is invisible from the mode's name.
  const auto cow = lb::iceberg_delete_mode_support("copy-on-write");
  LB_CHECK(cow.known && cow.implemented);
  LB_CHECK(cow.note.find("FILE size") != std::string::npos);
  LB_CHECK(cow.note.find("no delete files") != std::string::npos);

  // Every known mode is now implemented, so nothing is refused for being unbuilt — only an
  // unrecognised name is.
  for (const char* mode : {"equality", "position", "copy-on-write"}) {
    LB_CHECK(lb::iceberg_delete_mode_support(mode).implemented);
  }

  const auto bad = lb::iceberg_delete_mode_support("append-only");
  LB_CHECK(!bad.known && !bad.implemented);
}

LB_TEST(iceberg_check_surfaces_the_delete_mode_as_a_warning_not_a_pass) {
  // A working mode still warrants a WARN: the choice is permanent once the table has data, and a
  // silent PASS would let it go unconsidered.
  lb::Config cfg;
  lb::SinkIceberg ib;
  ib.bucket = "b";
  ib.table = "t";
  ib.delete_mode = "equality";
  cfg.sink_iceberg = ib;

  std::vector<lb::CheckResult> out;
  lb::check_iceberg_delete_mode(cfg, out);
  LB_CHECK(out.size() == 1);
  if (!out.empty()) {
    LB_CHECK(out[0].status == lb::CheckStatus::warn);
    LB_CHECK(out[0].detail.find("cannot be changed once the table has data") != std::string::npos);
  }

  // An implemented mode is still a warning, with its own trade named.
  cfg.sink_iceberg->delete_mode = "position";
  out.clear();
  lb::check_iceberg_delete_mode(cfg, out);
  LB_CHECK(out.size() == 1);
  if (!out.empty()) LB_CHECK(out[0].status == lb::CheckStatus::warn);

  // copy-on-write is implemented too, so it also warns rather than failing.
  cfg.sink_iceberg->delete_mode = "copy-on-write";
  out.clear();
  lb::check_iceberg_delete_mode(cfg, out);
  LB_CHECK(out.size() == 1);
  if (!out.empty()) LB_CHECK(out[0].status == lb::CheckStatus::warn);

  // An unrecognised mode still fails, with the config exit code so a script can act on it.
  cfg.sink_iceberg->delete_mode = "append-only";
  out.clear();
  lb::check_iceberg_delete_mode(cfg, out);
  LB_CHECK(out.size() == 1);
  if (!out.empty()) {
    LB_CHECK(out[0].status == lb::CheckStatus::fail);
    LB_CHECK(out[0].error_class == lb::ErrorClass::config);
  }

  // No Iceberg sink means no check at all, rather than a spurious pass.
  lb::Config none;
  out.clear();
  lb::check_iceberg_delete_mode(none, out);
  LB_CHECK(out.empty());
}
