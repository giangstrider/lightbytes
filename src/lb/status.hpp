#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/schema.hpp"

namespace lb {

// A live view of one pipeline, assembled from the source's slot catalog and
// the destination's watermark. Both ends are queried because disagreement
// between them is itself the interesting signal.
struct PipelineStatus {
  // Which capture mechanism produced this. `diagnose()` branches on it, because the
  // failure modes genuinely differ: a Postgres slot pins WAL until we acknowledge, so
  // the risk is filling the source's disk; a MySQL binlog expires on the server's own
  // schedule whatever we do, so the risk is falling behind its retention.
  SourceKind source = SourceKind::postgres;
  // Source-neutral rendering, so `status` does not have to know what a slot is. Set by
  // every source; the typed Postgres fields below are set only by the Postgres one.
  std::string capture_label = "slot";    // what to call it: "slot", "binlog"
  std::string capture_state;            // "present, idle", "streaming", "PURGED"
  std::string source_end_text;          // end of the source's log
  std::string capture_floor_text;       // oldest position still available
  std::string sink_watermark_text;      // what the destination has durably applied

  bool slot_exists = false;
  bool slot_active = false;
  std::string wal_status;           // reserved | extended | unreserved | lost
  std::string invalidation_reason;  // empty when healthy
  Lsn restart_lsn;
  Lsn confirmed_flush_lsn;
  Lsn current_wal_end;
  std::uint64_t retained_wal_bytes = 0;  // WAL the slot is pinning on the source
  std::string safe_wal_size;             // empty when max_slot_wal_keep_size is -1

  bool sink_reachable = false;
  Lsn sink_watermark;
  std::uint64_t lag_bytes = 0;  // end-of-WAL minus what the destination has

  std::uint64_t snapshot_partitions_done = 0;
  std::size_t published_tables = 0;
};

// Severity ladder for a finding: what an operator should do about it.
enum class Severity { info, warning, critical };

struct Finding {
  Severity severity;
  std::string title;
  std::string detail;
  std::string remediation;
};

std::expected<PipelineStatus, Error> read_status(const Config& cfg);

// Turns a status into ranked, actionable findings. This is `doctor`: every
// condition an operator can hit should arrive with a fix, not a stack trace.
std::vector<Finding> diagnose(const PipelineStatus& status);

std::string human_bytes(std::uint64_t bytes);

}  // namespace lb
