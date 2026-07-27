#include "lb/pivot.hpp"

#include <variant>

namespace lb {

namespace {

std::unexpected<Error> decode_error(std::string what) {
  return std::unexpected(Error{ErrorClass::decode, std::move(what)});
}

}  // namespace

ColumnBatch& Pivot::open_batch_for(const RelationInfo& rel) {
  auto it = open_.find(rel.oid);
  if (it != open_.end() && it->second->epoch() == rel.epoch) {
    return *it->second;
  }
  // No open batch, or the relation evolved: start a fresh one at the new epoch.
  auto batch = std::make_unique<ColumnBatch>(rel, next_batch_id_++);
  ColumnBatch& ref = *batch;
  open_[rel.oid] = std::move(batch);
  return ref;
}

void Pivot::seal_all(Output& out) {
  for (auto& [oid, batch] : open_) {
    if (batch && !batch->empty()) {
      batch->seal();
      out.sealed.push_back(BatchPtr(batch.release()));
    }
  }
  open_.clear();
}

std::expected<Pivot::Output, Error> Pivot::consume(const pgoutput::Msg& msg,
                                                   std::chrono::steady_clock::time_point now) {
  Output out;

  if (const auto* begin = std::get_if<pgoutput::BeginMsg>(&msg)) {
    if (in_txn_) return decode_error("Begin inside an open transaction");
    in_txn_ = true;
    txn_xid_ = begin->xid;
    // Begin carries the transaction's final (commit) LSN, so rows can be
    // stamped with their commit LSN as they arrive.
    txn_commit_lsn_ = begin->final_lsn;
    txn_commit_ts_ = begin->commit_ts_us;
    txn_seq_ = 0;
    return out;
  }

  if (const auto* commit = std::get_if<pgoutput::CommitMsg>(&msg)) {
    if (!in_txn_) return decode_error("Commit without a Begin");
    in_txn_ = false;
    // Transaction boundary: the only point at which sealing is allowed, so a
    // batch never contains a partial transaction.
    bool seal_now = false;
    for (const auto& [oid, batch] : open_) {
      if (batch && batch->should_seal(policy_, now)) {
        seal_now = true;
        break;
      }
    }
    if (seal_now) seal_all(out);
    (void)commit;
    return out;
  }

  if (const auto* rel_msg = std::get_if<pgoutput::RelationMsg>(&msg)) {
    const auto [info, change] = relations_.apply(*rel_msg);
    if (change == RelationChange::evolved) {
      // Schema epoch bumped: seal in-flight batches so no batch mixes epochs
      // (DESIGN §11 — data written under epoch N is never reinterpreted).
      out.epoch_changed = true;
      auto it = open_.find(info->oid);
      if (it != open_.end() && it->second && !it->second->empty()) {
        it->second->seal();
        out.sealed.push_back(BatchPtr(it->second.release()));
      }
      open_.erase(info->oid);
    }
    return out;
  }

  // --- protocol v2 streamed transactions -----------------------------------

  if (const auto* start = std::get_if<pgoutput::StreamStartMsg>(&msg)) {
    in_stream_ = true;
    stream_xid_ = start->xid;
    return out;
  }

  if (std::get_if<pgoutput::StreamStopMsg>(&msg) != nullptr) {
    in_stream_ = false;
    return out;
  }

  if (const auto* sc = std::get_if<pgoutput::StreamCommitMsg>(&msg)) {
    in_stream_ = false;
    const auto it = staged_.find(sc->xid);
    if (it == staged_.end()) return out;  // nothing buffered (e.g. resumed mid-stream)
    // Only now is the commit LSN known: stamp every buffered row with it, so
    // streamed and non-streamed transactions are indistinguishable downstream.
    for (auto& [oid, batch] : it->second) {
      if (!batch || batch->empty()) continue;
      batch->stamp_transaction(sc->commit_lsn, sc->commit_ts_us);
      batch->seal();
      out.sealed.push_back(BatchPtr(batch.release()));
    }
    staged_.erase(it);
    return out;
  }

  if (const auto* abort = std::get_if<pgoutput::StreamAbortMsg>(&msg)) {
    // A Stream Abort may name a SUBtransaction. We do not track subtransaction
    // boundaries yet, so only a whole-transaction abort (xid == sub_xid) is
    // safe to act on; a subtransaction abort would need finer bookkeeping than
    // discarding the xid, and dropping the whole buffer would lose committed
    // sibling work.
    if (abort->sub_xid != 0 && abort->sub_xid != abort->xid) {
      return decode_error(
          "Stream Abort for subtransaction " + std::to_string(abort->sub_xid) + " of xid " +
          std::to_string(abort->xid) +
          " — subtransaction-granular abort is not supported yet; run with streaming=off");
    }
    staged_.erase(abort->xid);
    in_stream_ = false;
    return out;
  }

  const auto append_change = [&](std::uint32_t rel_oid, Op op,
                                 const pgoutput::TupleData& tuple)
      -> std::expected<void, Error> {
    const RelationInfo* rel = relations_.find(rel_oid);
    if (rel == nullptr) {
      // Protocol guarantees a Relation message precedes the first DML for a
      // relation; missing it means we joined the stream mid-flight or the
      // publisher misbehaved.
      return std::unexpected(Error{ErrorClass::decode,
                                   "DML for unknown relation oid " + std::to_string(rel_oid)});
    }
    if (tuple.cells.size() != rel->columns.size()) {
      return std::unexpected(Error{
          ErrorClass::decode,
          "tuple has " + std::to_string(tuple.cells.size()) + " cells, relation " +
              rel->qualified_name() + " has " + std::to_string(rel->columns.size())});
    }
    if (in_stream_) {
      // Buffer per xid: the commit LSN is not known until Stream Commit, and
      // chunks of other transactions may arrive in between.
      auto& per_relation = staged_[stream_xid_];
      auto slot = per_relation.find(rel->oid);
      if (slot == per_relation.end() || slot->second->epoch() != rel->epoch) {
        per_relation[rel->oid] = std::make_unique<ColumnBatch>(*rel, next_batch_id_++);
        slot = per_relation.find(rel->oid);
      }
      slot->second->append(op, Lsn{0}, 0, static_cast<std::uint32_t>(slot->second->rows()),
                           tuple.cells);
      return {};
    }
    ColumnBatch& batch = open_batch_for(*rel);
    batch.append(op, txn_commit_lsn_, txn_commit_ts_, txn_seq_++, tuple.cells);
    return {};
  };

  if (const auto* ins = std::get_if<pgoutput::InsertMsg>(&msg)) {
    if (auto r = append_change(ins->rel_oid, Op::insert, ins->new_tuple); !r) {
      return std::unexpected(r.error());
    }
    return out;
  }
  if (const auto* upd = std::get_if<pgoutput::UpdateMsg>(&msg)) {
    if (auto r = append_change(upd->rel_oid, Op::update, upd->new_tuple); !r) {
      return std::unexpected(r.error());
    }
    return out;
  }
  if (const auto* del = std::get_if<pgoutput::DeleteMsg>(&msg)) {
    if (auto r = append_change(del->rel_oid, Op::del, del->old_tuple); !r) {
      return std::unexpected(r.error());
    }
    return out;
  }
  if (const auto* trunc = std::get_if<pgoutput::TruncateMsg>(&msg)) {
    // Ordering matters: pending changes must land before the truncate.
    seal_all(out);
    out.truncated = trunc->rel_oids;
    return out;
  }

  // Origin / Type / logical Message carry no row data for v0.1.
  return out;
}

std::uint64_t Pivot::staged_rows() const {
  std::uint64_t total = 0;
  for (const auto& [xid, per_relation] : staged_) {
    for (const auto& [oid, batch] : per_relation) {
      if (batch) total += batch->rows();
    }
  }
  return total;
}

std::uint64_t Pivot::buffered_rows() const {
  std::uint64_t total = staged_rows();
  for (const auto& [oid, batch] : open_) {
    if (batch) total += batch->rows();
  }
  return total;
}

Pivot::Output Pivot::flush() {
  Output out;
  // Only safe between transactions; mid-transaction flushes would break the
  // no-partial-transaction contract.
  if (!in_txn_) seal_all(out);
  return out;
}

}  // namespace lb
