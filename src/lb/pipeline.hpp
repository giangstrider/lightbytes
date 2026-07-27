#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"

namespace lb {

struct PipelineStats {
  std::uint64_t frames = 0;
  std::uint64_t batches_applied = 0;
  std::uint64_t rows_in = 0;
  std::uint64_t rows_applied = 0;
  Lsn watermark;
};

struct PipelineOptions {
  // Stop after this many applied rows (0 = run forever). Test hook.
  std::uint64_t stop_after_rows = 0;
  // Stop once caught up to end-of-WAL with nothing in flight. Test hook.
  bool stop_when_caught_up = false;
  bool verbose = false;
  // Pin tail sizing regardless of lag: determinism over throughput.
  bool static_sizing = false;
  // Loopback admin listener; 0 disables it. 9090 would collide with
  // Prometheus itself, hence 7644.
  std::uint16_t admin_port = 7644;
};

// Runs the Pg -> Pg CDC pipeline: receiver -> parser -> pivot -> sink.
//
// v0.1 runs every stage on one thread. That is safe as long as an apply cycle
// finishes well inside wal_sender_timeout; the receiver answers keepalives on
// every poll. The T0/T1/committer thread split (DESIGN §4) lands in v0.2 with
// the drain controller.
std::expected<PipelineStats, Error> run_pipeline(const Config& cfg,
                                                 const PipelineOptions& opts,
                                                 const std::atomic<bool>& stop);

}  // namespace lb
