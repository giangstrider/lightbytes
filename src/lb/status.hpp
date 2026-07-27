#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"

namespace lb {

// A live view of one pipeline, assembled from the source's slot catalog and
// the destination's watermark. Both ends are queried because disagreement
// between them is itself the interesting signal.
struct PipelineStatus {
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
