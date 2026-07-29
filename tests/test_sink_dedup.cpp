// Per-PK collapse in the Postgres sink.
//
// The interesting cases are all about the third cell state. An unchanged-TOAST
// cell is a reference to the value the destination already holds, so it is only
// meaningful if nothing collapsed away from this group changed that column.
// These tests pin the resolution, because getting it wrong silently writes NULL
// or a stale value over real data (invariant 3) and no unit test covered it.

#include <span>
#include <string>
#include <vector>

#include "lb/relation.hpp"
#include "lb/sink/postgres.hpp"
#include "lb_test.hpp"

namespace {

using lb::CellState;
using lb::ColumnBatch;
using lb::Op;
using lb::sink::StagedRow;

lb::RelationInfo users() {
  lb::RelationDescriptor r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = "users";
  r.replident = 'd';
  r.columns.push_back({.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true});
  r.columns.push_back({.name = "score", .source_type_id = 23, .source_type_mod = -1, .is_key = false});
  r.columns.push_back({.name = "bio", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16384);
}

lb::Cell text(const std::string& s) {
  return {.kind = lb::CellKind::text,
          .data = std::span<const std::byte>(reinterpret_cast<const std::byte*>(s.data()),
                                             s.size())};
}
lb::Cell null_cell() { return {.kind = lb::CellKind::null, .data = {}}; }
lb::Cell toast() {
  return {.kind = lb::CellKind::unchanged_toast, .data = {}};
}

// Resolves what would actually be staged for one column, the way
// copy_into_staging does.
struct Resolved {
  CellState state;
  std::string value;
};
Resolved resolve(const StagedRow& staged, const std::vector<const ColumnBatch*>& batches,
                 std::size_t col) {
  const auto [b, r] = staged.source_of(col);
  const auto state = batches[b]->state_at(r, col);
  return {state, state == CellState::value ? std::string(batches[b]->value_at(r, col)) : ""};
}

}  // namespace

LB_TEST(dedup_keeps_last_row_per_key) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s1 = "10", s2 = "20", bio = "big";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(s1), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(s2), text(bio)});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(rows[0].row == 1);
  LB_CHECK(resolve(rows[0], batches, 1).value == "20");
}

LB_TEST(dedup_recovers_toast_value_written_by_superseded_insert) {
  // INSERT carries the full value; the UPDATE in the same transaction reports it
  // unchanged. The destination has no such row yet, so resolving the cell there
  // would write NULL.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s1 = "10", s2 = "20", bio = "the-big-value";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(s1), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(s2), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  const auto bio_cell = resolve(rows[0], batches, 2);
  LB_CHECK(bio_cell.state == CellState::value);
  LB_CHECK(bio_cell.value == "the-big-value");
  // The row itself is still the newest one.
  LB_CHECK(resolve(rows[0], batches, 1).value == "20");
}

LB_TEST(dedup_recovers_toast_value_written_by_superseded_update) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s = "10", rewritten = "rewritten-big";
  b.append(Op::update, lb::Lsn{100}, 0, 0, {text(id), text(s), text(rewritten)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(s), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(resolve(rows[0], batches, 2).value == "rewritten-big");
}

LB_TEST(dedup_carries_toast_value_across_a_chain_of_updates) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s = "1", bio = "original";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(s), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(s), toast()});
  b.append(Op::update, lb::Lsn{300}, 0, 2, {text(id), text(s), toast()});
  b.append(Op::update, lb::Lsn{400}, 0, 3, {text(id), text(s), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(rows[0].row == 3);
  LB_CHECK(resolve(rows[0], batches, 2).value == "original");
}

LB_TEST(dedup_resolves_toast_across_batches) {
  // Group commit hands several sealed batches to one apply; the value may have
  // been written in an earlier one.
  const auto rel = users();
  ColumnBatch first(rel, 1), second(rel, 2);
  std::string id = "1", s = "1", bio = "from-first-batch";
  first.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(s), text(bio)});
  first.seal();
  second.append(Op::update, lb::Lsn{200}, 0, 0, {text(id), text(s), toast()});
  second.seal();

  const std::vector<const ColumnBatch*> batches{&first, &second};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0, 1});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(rows[0].batch == 1);
  const auto bio_cell = resolve(rows[0], batches, 2);
  LB_CHECK(bio_cell.state == CellState::value);
  LB_CHECK(bio_cell.value == "from-first-batch");
}

LB_TEST(dedup_leaves_unresolvable_toast_to_the_destination) {
  // A lone update that touches nothing else: the value genuinely lives only in
  // the destination, and the cell must stay unchanged-TOAST so the mask
  // preserves it. Resolving it to NULL here is the corruption this guards.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s = "9";
  b.append(Op::update, lb::Lsn{100}, 0, 0, {text(id), text(s), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(rows[0].cells.empty());
  LB_CHECK(resolve(rows[0], batches, 2).state == CellState::unchanged_toast);
}

LB_TEST(dedup_preserves_null_written_by_a_superseded_row) {
  // NULL is not unchanged-TOAST: a column explicitly set to NULL and then left
  // alone must stay NULL, not inherit some older value.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s = "1";
  b.append(Op::update, lb::Lsn{100}, 0, 0, {text(id), text(s), null_cell()});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(s), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(resolve(rows[0], batches, 2).state == CellState::null);
}

LB_TEST(dedup_keeps_keys_separate) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id1 = "1", id2 = "2", s = "1", bio1 = "one", bio2 = "two";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id1), text(s), text(bio1)});
  b.append(Op::insert, lb::Lsn{110}, 0, 1, {text(id2), text(s), text(bio2)});
  b.append(Op::update, lb::Lsn{200}, 0, 2, {text(id1), text(s), toast()});
  b.append(Op::update, lb::Lsn{210}, 0, 3, {text(id2), text(s), toast()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 2);
  LB_CHECK(resolve(rows[0], batches, 2).value == "one");
  LB_CHECK(resolve(rows[1], batches, 2).value == "two");
}

LB_TEST(dedup_survivor_delete_stays_a_delete) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", s = "1", bio = "big";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(s), text(bio)});
  b.append(Op::del, lb::Lsn{200}, 0, 1, {text(id), null_cell(), null_cell()});
  b.seal();

  const std::vector<const ColumnBatch*> batches{&b};
  const auto rows = lb::sink::dedup_staged_rows(rel, batches, {0});
  LB_CHECK(rows.size() == 1);
  LB_CHECK(batches[rows[0].batch]->op_at(rows[0].row) == Op::del);
}
