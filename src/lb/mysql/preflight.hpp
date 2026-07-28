#pragma once

#include <string>
#include <vector>

#include "lb/check.hpp"
#include "lb/config.hpp"
#include "lb/mysql/conn.hpp"
#include "lb/status.hpp"

namespace lb::mysql {

// Source-side preflights for MySQL.
//
// These are not a courtesy. Unlike a Postgres publication, which the server enforces,
// almost everything that makes a MySQL binlog decodable is a *server variable the
// operator can change at any time* — and getting one of them wrong does not produce an
// error, it produces a stream that decodes into plausible wrong values:
//
//   binlog_row_metadata != FULL  -> no column names and no signedness, so 4294967295
//                                   reads as -1 and columns are matched by position
//   binlog_row_image != FULL     -> unchanged columns arrive absent, which this source
//                                   does not yet map onto CellState::unchanged_toast
//   gtid_mode != ON              -> no resumable position that survives a failover
//   binlog_format != ROW         -> statements instead of rows; nothing to decode
//
// So each of these is a hard failure before anything streams, with the exact SQL to fix
// it in the detail. That is the same posture as the Postgres preflights: refuse early
// rather than produce a wrong answer late.
std::vector<CheckResult> run_preflights(const Config& cfg, bool offline);

// The server facts the preflights and `status` both read. Separated so `status` does
// not re-derive them and so the assessment below is a pure function of them.
struct ServerFacts {
  std::string version;        // @@version, e.g. "8.0.46"
  std::uint32_t major = 0;
  std::uint32_t minor = 0;
  bool is_mariadb = false;
  std::string binlog_format;
  std::string binlog_row_image;
  std::string binlog_row_metadata;
  std::string gtid_mode;
  std::string enforce_gtid_consistency;
  std::string binlog_transaction_compression;
  std::uint32_t server_id = 0;
  std::uint64_t binlog_expire_seconds = 0;
  // GTIDs the server has, and GTIDs it has already thrown away. `gtid_purged` is the
  // exact analogue of a Postgres slot's invalidation: a watermark not contained in
  // (executed - purged) cannot be resumed from and needs a fresh snapshot.
  std::string gtid_executed;
  std::string gtid_purged;
  // Current log file and its size, for the lag figure.
  std::string current_file;
  std::uint64_t current_position = 0;
  std::uint64_t total_binlog_bytes = 0;
  bool has_replication_slave = false;
  bool has_replication_client = false;
};

std::expected<ServerFacts, Error> read_server_facts(Conn& conn);

// Which of the tables the config selects actually exist, have a primary key, and use
// only types this source can decode. A table with no primary key cannot have its
// changes identified at all, so it is a failure rather than a warning.
struct TableFinding {
  std::string qualified_name;
  bool exists = false;
  bool has_primary_key = false;
  // Types this source refuses by name rather than decoding into a plausible wrong
  // value: JSON, GEOMETRY, BIT, ENUM, SET.
  std::vector<std::string> undecodable_columns;
};

std::expected<std::vector<TableFinding>, Error> inspect_tables(Conn& conn,
                                                              const TablesConfig& tables);

// Whether a recorded position can still be resumed from. The MySQL analogue of
// `assess_slot`, and pure for the same reason: the interesting cases (a purged history, a
// destination fed from a different server) are set operations that deserve unit tests
// rather than a live server.
enum class BinlogHealth {
  ok,            // every applied transaction is still in the binlog
  fresh,         // nothing applied yet, so nothing to resume
  history_lost,  // the source purged transactions we had applied -> resnapshot
  foreign,       // the position names transactions this server never ran
};

struct BinlogAssessment {
  BinlogHealth health = BinlogHealth::ok;
  std::string reason;
};

BinlogAssessment assess_binlog(const std::string& watermark_gtids,
                               const std::string& gtid_executed,
                               const std::string& gtid_purged);

std::expected<PipelineStatus, Error> read_status(const Config& cfg);

}  // namespace lb::mysql
