#include "lb/pivot.hpp"

#include <string>
#include <vector>

#include "lb_test.hpp"

namespace {

using lb::CellState;
using lb::Op;

lb::pgoutput::RelationMsg users_relation(std::uint32_t epoch_marker = 0) {
  lb::pgoutput::RelationMsg r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = "users";
  r.replident = 'd';
  r.columns.push_back({.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true});
  r.columns.push_back({.name = "email", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  r.columns.push_back({.name = "payload", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  if (epoch_marker > 0) {
    r.columns.push_back(
        {.name = "added_col", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  }
  return r;
}

// Cells backed by caller-owned strings (mirrors spans into a frame buffer).
lb::pgoutput::Cell text_cell(const std::string& s) {
  return {.kind = lb::pgoutput::CellKind::text,
          .data = std::span<const std::byte>(reinterpret_cast<const std::byte*>(s.data()),
                                             s.size())};
}
lb::pgoutput::Cell null_cell() { return {.kind = lb::pgoutput::CellKind::null, .data = {}}; }
lb::pgoutput::Cell toast_cell() {
  return {.kind = lb::pgoutput::CellKind::unchanged_toast, .data = {}};
}

lb::pgoutput::BeginMsg begin(std::uint64_t lsn, std::uint32_t xid) {
  return {.final_lsn = lb::Lsn{lsn}, .commit_ts_us = 1000, .xid = xid};
}
lb::pgoutput::CommitMsg commit(std::uint64_t lsn) {
  return {.flags = 0, .commit_lsn = lb::Lsn{lsn}, .end_lsn = lb::Lsn{lsn + 1},
          .commit_ts_us = 1000};
}

}  // namespace

LB_TEST(pivot_builds_batch_from_transaction) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();

  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.consume(begin(0x1000, 7), now).has_value());

  std::string id = "42", email = "a@x.io", payload = "hello";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(id), text_cell(email), text_cell(payload)};
  LB_CHECK(pivot.consume(ins, now).has_value());

  // Nothing sealed mid-transaction.
  LB_CHECK(pivot.in_transaction());

  // Commit with the linger already elapsed seals the batch.
  const auto later = now + std::chrono::milliseconds(500);
  const auto out = pivot.consume(commit(0x1000), later);
  LB_CHECK(out.has_value());
  if (!out) return;
  LB_CHECK(out->sealed.size() == 1);
  if (out->sealed.empty()) return;

  const auto& batch = *out->sealed[0];
  LB_CHECK(batch.rows() == 1);
  LB_CHECK(batch.column_count() == 3);
  LB_CHECK(batch.relation().qualified_name() == "public.users");
  LB_CHECK(batch.op_at(0) == Op::insert);
  LB_CHECK(batch.lsn_at(0).value == 0x1000u);
  LB_CHECK(batch.txn_seq_at(0) == 0u);
  LB_CHECK(batch.value_at(0, 0) == "42");
  LB_CHECK(batch.value_at(0, 2) == "hello");
  LB_CHECK(batch.sealed());
}

LB_TEST(pivot_never_seals_mid_transaction) {
  lb::SealPolicy tiny;
  tiny.max_rows = 2;  // trigger fires well inside the transaction
  lb::Pivot pivot(tiny);
  const auto now = std::chrono::steady_clock::now();

  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.consume(begin(0x2000, 8), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  for (int i = 0; i < 10; ++i) {
    const auto out = pivot.consume(ins, now);
    LB_CHECK(out.has_value());
    // The size trigger is armed, but a partial transaction must never seal.
    if (out) LB_CHECK(out->sealed.empty());
  }

  const auto out = pivot.consume(commit(0x2000), now);
  LB_CHECK(out.has_value());
  if (out) {
    LB_CHECK(out->sealed.size() == 1);
    if (!out->sealed.empty()) LB_CHECK(out->sealed[0]->rows() == 10);
  }
}

LB_TEST(pivot_batches_span_multiple_whole_transactions) {
  lb::SealPolicy big;  // defaults: nothing will trigger during this test
  lb::Pivot pivot(big);
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  for (std::uint64_t t = 0; t < 3; ++t) {
    LB_CHECK(pivot.consume(begin(0x3000 + t, static_cast<std::uint32_t>(t)), now).has_value());
    LB_CHECK(pivot.consume(ins, now).has_value());
    const auto out = pivot.consume(commit(0x3000 + t), now);
    LB_CHECK(out.has_value() && out->sealed.empty());  // accumulating
  }

  const auto flushed = pivot.flush();
  LB_CHECK(flushed.sealed.size() == 1);
  if (!flushed.sealed.empty()) {
    const auto& b = *flushed.sealed[0];
    LB_CHECK(b.rows() == 3);
    LB_CHECK(b.first_lsn().value == 0x3000u);
    LB_CHECK(b.last_lsn().value == 0x3002u);
    // Each row carries its own transaction's commit LSN.
    LB_CHECK(b.lsn_at(0).value == 0x3000u);
    LB_CHECK(b.lsn_at(2).value == 0x3002u);
  }
}

LB_TEST(pivot_preserves_three_cell_states) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.consume(begin(0x4000, 9), now).has_value());

  std::string id = "7", email = "b@x.io";
  lb::pgoutput::UpdateMsg upd;
  upd.rel_oid = 16384;
  // payload is an unchanged TOAST value — must NOT become NULL.
  upd.new_tuple.cells = {text_cell(id), text_cell(email), toast_cell()};
  LB_CHECK(pivot.consume(upd, now).has_value());

  lb::pgoutput::UpdateMsg upd2;
  upd2.rel_oid = 16384;
  upd2.new_tuple.cells = {text_cell(id), null_cell(), text_cell(email)};
  LB_CHECK(pivot.consume(upd2, now).has_value());

  const auto out = pivot.consume(commit(0x4000),
                                 now + std::chrono::milliseconds(500));
  LB_CHECK(out.has_value());
  if (!out || out->sealed.empty()) return;
  const auto& b = *out->sealed[0];
  LB_CHECK(b.rows() == 2);
  LB_CHECK(b.state_at(0, 2) == CellState::unchanged_toast);
  LB_CHECK(b.state_at(1, 1) == CellState::null);
  LB_CHECK(b.state_at(1, 2) == CellState::value);
  LB_CHECK(b.state_at(0, 2) != b.state_at(1, 1));  // the states are distinct
}

LB_TEST(pivot_seals_on_schema_epoch_change) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.consume(begin(0x5000, 10), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(commit(0x5000), now).has_value());

  // ADD COLUMN arrives as a re-sent Relation message with a new definition.
  const auto out = pivot.consume(users_relation(/*epoch_marker=*/1), now);
  LB_CHECK(out.has_value());
  if (!out) return;
  LB_CHECK(out->epoch_changed);
  LB_CHECK(out->sealed.size() == 1);
  if (!out->sealed.empty()) LB_CHECK(out->sealed[0]->epoch() == 1u);

  // Rows after the change land in a batch at the new epoch with 4 columns.
  LB_CHECK(pivot.consume(begin(0x5100, 11), now).has_value());
  lb::pgoutput::InsertMsg ins4;
  ins4.rel_oid = 16384;
  ins4.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v), text_cell(v)};
  LB_CHECK(pivot.consume(ins4, now).has_value());
  const auto out2 = pivot.consume(commit(0x5100), now + std::chrono::milliseconds(500));
  LB_CHECK(out2.has_value());
  if (out2 && !out2->sealed.empty()) {
    LB_CHECK(out2->sealed[0]->epoch() == 2u);
    LB_CHECK(out2->sealed[0]->column_count() == 4);
  }
}

LB_TEST(pivot_rejects_protocol_violations) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();

  // DML before any Relation message.
  std::string v = "x";
  lb::pgoutput::InsertMsg orphan;
  orphan.rel_oid = 999;
  orphan.new_tuple.cells = {text_cell(v)};
  LB_CHECK(pivot.consume(begin(0x6000, 12), now).has_value());
  LB_CHECK(!pivot.consume(orphan, now).has_value());

  // Cell count not matching the relation.
  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  lb::pgoutput::InsertMsg wrong_width;
  wrong_width.rel_oid = 16384;
  wrong_width.new_tuple.cells = {text_cell(v)};  // relation has 3 columns
  LB_CHECK(!pivot.consume(wrong_width, now).has_value());

  // Nested Begin.
  LB_CHECK(!pivot.consume(begin(0x6100, 13), now).has_value());
}

LB_TEST(pivot_reports_rows_it_is_still_holding) {
  // The pipeline's caught-up test used to consider only sealed batches. A
  // committed transaction whose batch has not sealed yet is invisible there, so
  // the pivot looks idle while it still holds rows — and treating that as caught
  // up lets the reported flush position cover rows that are only in memory.
  lb::Pivot pivot;  // default policy: nothing triggers at a fixed `now`
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.buffered_rows() == 0);

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  LB_CHECK(pivot.consume(begin(0xA000, 20), now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  const auto out = pivot.consume(commit(0xA000), now);
  LB_CHECK(out.has_value() && out->sealed.empty());

  // The trap: not in a transaction, nothing sealed, yet two rows are held.
  LB_CHECK(!pivot.in_transaction());
  LB_CHECK(pivot.buffered_rows() == 2);

  const auto flushed = pivot.flush();
  LB_CHECK(flushed.sealed.size() == 1);
  LB_CHECK(pivot.buffered_rows() == 0);
}

LB_TEST(pivot_counts_streamed_rows_as_buffered_too) {
  // Mid-stream the pivot is neither in a transaction nor holding an open batch,
  // but a large in-progress transaction can be sitting in per-xid staging.
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 900}, now).has_value());
  for (int i = 0; i < 4; ++i) LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());

  LB_CHECK(!pivot.in_transaction());
  LB_CHECK(!pivot.in_stream());
  LB_CHECK(pivot.buffered_rows() == 4);

  LB_CHECK(pivot.consume(
                   lb::pgoutput::StreamCommitMsg{.xid = 900, .commit_lsn = lb::Lsn{0xB000}}, now)
               .has_value());
  LB_CHECK(pivot.buffered_rows() == 0);
}

LB_TEST(relation_cache_tracks_epochs) {
  lb::RelationCache cache;
  const auto [a, change_a] = cache.apply(users_relation());
  LB_CHECK(change_a == lb::RelationChange::added);
  LB_CHECK(a->epoch == 1u);
  LB_CHECK(a->key_indices().size() == 1);

  const auto [b, change_b] = cache.apply(users_relation());
  LB_CHECK(change_b == lb::RelationChange::unchanged);
  LB_CHECK(b->epoch == 1u);

  const auto [c, change_c] = cache.apply(users_relation(/*epoch_marker=*/1));
  LB_CHECK(change_c == lb::RelationChange::evolved);
  LB_CHECK(c->epoch == 2u);
  LB_CHECK(c->columns.size() == 4);
  LB_CHECK(cache.size() == 1);
}

// --- protocol v2 streamed transactions --------------------------------------

LB_TEST(pivot_streams_large_transaction_and_stamps_at_commit) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  // Chunk 1
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 77, .first_segment = true}, now)
               .has_value());
  LB_CHECK(pivot.in_stream());
  for (int i = 0; i < 5; ++i) {
    const auto out = pivot.consume(ins, now);
    LB_CHECK(out.has_value());
    if (out) LB_CHECK(out->sealed.empty());  // nothing emitted mid-stream
  }
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());
  LB_CHECK(!pivot.in_stream());
  LB_CHECK(pivot.staged_rows() == 5);

  // Chunk 2 for the same xid
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 77, .first_segment = false}, now)
               .has_value());
  for (int i = 0; i < 3; ++i) LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());
  LB_CHECK(pivot.staged_rows() == 8);

  // Commit: only now is the LSN known, and every buffered row gets it.
  const auto out = pivot.consume(
      lb::pgoutput::StreamCommitMsg{
          .xid = 77, .flags = 0, .commit_lsn = lb::Lsn{0x7000}, .end_lsn = lb::Lsn{0x7001},
          .commit_ts_us = 4242},
      now);
  LB_CHECK(out.has_value());
  if (!out) return;
  LB_CHECK(out->sealed.size() == 1);
  LB_CHECK(pivot.staged_rows() == 0);
  if (out->sealed.empty()) return;
  const auto& b = *out->sealed[0];
  LB_CHECK(b.rows() == 8);
  LB_CHECK(b.first_lsn().value == 0x7000u);
  for (std::size_t i = 0; i < b.rows(); ++i) LB_CHECK(b.lsn_at(i).value == 0x7000u);
}

LB_TEST(pivot_interleaves_streams_by_xid) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  // Two in-progress transactions interleaving on the wire.
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 100}, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());

  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 200}, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());

  LB_CHECK(pivot.staged_transactions() == 2);
  LB_CHECK(pivot.staged_rows() == 3);

  // Committing one must not disturb the other.
  const auto out = pivot.consume(
      lb::pgoutput::StreamCommitMsg{.xid = 100, .commit_lsn = lb::Lsn{0x8000}}, now);
  LB_CHECK(out.has_value());
  if (out) {
    LB_CHECK(out->sealed.size() == 1);
    if (!out->sealed.empty()) LB_CHECK(out->sealed[0]->rows() == 1);
  }
  LB_CHECK(pivot.staged_transactions() == 1);
  LB_CHECK(pivot.staged_rows() == 2);
}

LB_TEST(pivot_abort_discards_only_that_transaction) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());

  std::string v = "x";
  lb::pgoutput::InsertMsg ins;
  ins.rel_oid = 16384;
  ins.new_tuple.cells = {text_cell(v), text_cell(v), text_cell(v)};

  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 300}, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 400}, now).has_value());
  LB_CHECK(pivot.consume(ins, now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStopMsg{}, now).has_value());

  const auto out = pivot.consume(
      lb::pgoutput::StreamAbortMsg{.xid = 300, .sub_xid = 300}, now);
  LB_CHECK(out.has_value());
  if (out) LB_CHECK(out->sealed.empty());  // aborted work is discarded, not emitted
  LB_CHECK(pivot.staged_transactions() == 1);

  // The surviving transaction still commits normally.
  const auto out2 = pivot.consume(
      lb::pgoutput::StreamCommitMsg{.xid = 400, .commit_lsn = lb::Lsn{0x9000}}, now);
  LB_CHECK(out2.has_value());
  if (out2) LB_CHECK(out2->sealed.size() == 1);
}

LB_TEST(pivot_rejects_subtransaction_abort_rather_than_guessing) {
  lb::Pivot pivot;
  const auto now = std::chrono::steady_clock::now();
  LB_CHECK(pivot.consume(users_relation(), now).has_value());
  LB_CHECK(pivot.consume(lb::pgoutput::StreamStartMsg{.xid = 500}, now).has_value());
  // Discarding the whole xid here would drop committed sibling work; erroring
  // is the honest response until subtransaction tracking exists.
  const auto out = pivot.consume(
      lb::pgoutput::StreamAbortMsg{.xid = 500, .sub_xid = 501}, now);
  LB_CHECK(!out.has_value());
}
