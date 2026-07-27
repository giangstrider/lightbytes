#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pgoutput/parser.hpp"
#include "lb/relation.hpp"

namespace lb {

// T1's assemble+pivot stage: consumes parsed pgoutput messages, maintains the
// relation cache and transaction context, and emits sealed ColumnBatches.
//
// Batch/transaction contract (the mechanical basis of prefix consistency,
// DESIGN §2 principle 2 of the semantic contract): a batch may contain many
// COMPLETE source transactions, but never a partial one. Size/time triggers
// arm a pending seal; the seal itself happens at the next commit boundary.
class Pivot {
 public:
  explicit Pivot(SealPolicy policy = {}) : policy_(policy) {}

  struct Output {
    std::vector<BatchPtr> sealed;          // ready for the sink, in commit order
    std::vector<std::uint32_t> truncated;  // relation oids hit by TRUNCATE
    bool epoch_changed = false;            // a relation definition evolved
  };

  // Feeds one message. Emits batches sealed as a result.
  std::expected<Output, Error> consume(const pgoutput::Msg& msg,
                                       std::chrono::steady_clock::time_point now =
                                           std::chrono::steady_clock::now());

  // Seals everything currently open (linger timer fired, or shutdown).
  Output flush();

  // The drain controller retunes sizing at runtime; a policy change applies
  // to the next seal decision, never retroactively to an open batch.
  void set_policy(SealPolicy policy) { policy_ = policy; }
  const SealPolicy& policy() const { return policy_; }

  const RelationCache& relations() const { return relations_; }
  bool in_transaction() const { return in_txn_; }

  // True between Stream Start and Stream Stop — the parser needs this to know
  // that data messages carry an xid prefix.
  bool in_stream() const { return in_stream_; }
  std::size_t staged_transactions() const { return staged_.size(); }
  std::uint64_t staged_rows() const;

  // Every row held here and not yet handed to the sink: open batches plus
  // per-xid streaming buffers. The pipeline must see zero before it may treat
  // the stream as caught up — reporting a flush position that covers rows still
  // sitting in memory would let the slot advance past them (see pipeline.cpp).
  std::uint64_t buffered_rows() const;
  Lsn current_commit_lsn() const { return txn_commit_lsn_; }
  std::uint64_t batches_sealed() const { return next_batch_id_ - 1; }

 private:
  ColumnBatch& open_batch_for(const RelationInfo& rel);
  void seal_all(Output& out);

  SealPolicy policy_;
  RelationCache relations_;
  std::map<std::uint32_t, std::unique_ptr<ColumnBatch>> open_;
  std::uint64_t next_batch_id_ = 1;

  bool in_txn_ = false;
  bool in_stream_ = false;
  std::uint32_t stream_xid_ = 0;
  // Per-xid staging for streamed transactions. Chunks of different xids
  // interleave on the wire, so everything is keyed by xid; a Stream Abort
  // discards exactly one transaction's buffer and nothing else.
  std::map<std::uint32_t, std::map<std::uint32_t, std::unique_ptr<ColumnBatch>>> staged_;
  std::uint32_t txn_xid_ = 0;
  Lsn txn_commit_lsn_;
  std::int64_t txn_commit_ts_ = 0;
  std::uint32_t txn_seq_ = 0;
};

}  // namespace lb
