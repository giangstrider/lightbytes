#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include "lb/batch.hpp"
#include "lb/config.hpp"
#include "lb/mysql/binlog_stream.hpp"
#include "lb/mysql_binlog/rows.hpp"
#include "lb/relation.hpp"
#include "lb/source/source.hpp"

namespace lb::mysql {

// MySQL binlog source.
//
// Owns the connection, the dump stream, the event decoder and the batch assembly —
// everything between the wire and a sealed batch, mirroring what PostgresSource owns
// on the other side. The seam is above all of that for the same reason: decoded
// values point into the receive buffer until they are copied into a batch's arena.
//
// The commit boundary is the XID event. That is what makes invariant 4 hold here:
// a batch is only ever sealed when a transaction has actually committed, so a batch
// can never contain a partial transaction. Statement-based transactions end with a
// COMMIT query event instead, and those are sealed the same way.
class MySqlSource final : public source::ISource {
 public:
  // `for_resync` matters here in a way it does not for Postgres. A resync's catch-up opens
  // a SECOND binlog dump alongside the live pipeline's, and MySQL evicts the first
  // connection the moment a second claims the same server_id — "A replica with the same
  // server_uuid/server_id as this replica has connected to the source". Postgres has no
  // equivalent because the two dumps are distinguished by slot name.
  static std::expected<std::unique_ptr<MySqlSource>, Error> open(const SourceMysql& cfg,
                                                                 const TablesConfig& tables,
                                                                 bool verbose,
                                                                 bool for_resync = false);

  std::expected<source::StartInfo, Error> start(const Position& resume_from,
                                                const std::atomic<bool>& stop) override;
  std::expected<source::SourceEvent, Error> poll(std::chrono::milliseconds timeout) override;
  source::SourceEvent flush() override;
  void acknowledge(const Position& durable) override;
  void on_idle(std::chrono::steady_clock::time_point now) override;
  Position end_position() const override;
  std::uint64_t buffered_rows() const override;
  bool in_transaction() const override { return in_transaction_; }
  void set_seal_policy(const SealPolicy& policy) override { policy_ = policy; }
  std::expected<void, Error> finish() override;

 private:
  MySqlSource(SourceMysql cfg, TablesConfig tables, bool verbose, bool for_resync)
      : cfg_(std::move(cfg)),
        tables_(std::move(tables)),
        verbose_(verbose),
        for_resync_(for_resync) {}

  // TABLE_MAP -> RelationInfo, with an epoch bump when the shape changes. The
  // relation id is the table map id, which MySQL reassigns freely, so the cache is
  // keyed on a stable hash of database and table name instead.
  const RelationInfo* resolve_relation(const mysql_binlog::TableMapEvent& map);
  bool selected(const std::string& database, const std::string& table) const;
  // Turns one decoded change into batch rows, sealing nothing — the seal happens at
  // the commit boundary.
  std::expected<void, Error> stage(const RelationInfo& rel, const mysql_binlog::RowsEvent& rows,
                                   mysql_binlog::EventType type);
  // Called at XID or a COMMIT query: stamps and seals.
  void commit_transaction(std::vector<BatchPtr>& out);

  SourceMysql cfg_;
  TablesConfig tables_;
  bool verbose_ = false;
  bool for_resync_ = false;
  SealPolicy policy_;

  std::optional<BinlogStream> stream_;
  RelationCache relations_;
  // table map id -> the relation it names, valid until the next map for that id.
  std::map<std::uint64_t, mysql_binlog::TableMapEvent> table_maps_;
  // Open batches, one per relation, filled between commit boundaries.
  std::map<std::uint32_t, std::unique_ptr<ColumnBatch>> open_;
  std::uint64_t next_batch_id_ = 1;
  std::uint32_t txn_seq_ = 0;
  bool in_transaction_ = false;

  // The transaction currently being assembled, and the position it commits at.
  GtidSet applied_;          // everything committed so far
  std::string pending_uuid_;
  std::uint64_t pending_gno_ = 0;
  std::int64_t commit_ts_us_ = 0;
};

}  // namespace lb::mysql
