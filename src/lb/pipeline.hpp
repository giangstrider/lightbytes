#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/position.hpp"

namespace lb {

namespace source {
class ISource;
}
namespace sink {
class ISink;
}

// Resync catch-up mode (DESIGN §7): the same receive-and-apply loop, but reading
// from the resync slot under its own progress row and applying exactly one
// relation into a shadow table. The live pipeline keeps running untouched on its
// own slot — that is what makes the eventual swap a rename rather than downtime.
struct ResyncTarget {
  std::string slot;          // resync slot, created with an exported snapshot
  std::string progress_id;   // the shadow's own apply_progress row
  std::string source_table;  // "public.orders"
  std::string shadow_ns;
  std::string shadow_table;
};

struct PipelineStats {
  std::uint64_t frames = 0;
  std::uint64_t batches_applied = 0;
  std::uint64_t rows_in = 0;
  std::uint64_t rows_applied = 0;
  // The source's own position, kind and all. Not an Lsn: a MySQL ordinal stored as one
  // reads back as a Postgres LSN and silently satisfies the replay guard.
  Position watermark;
  // Startup found the slot's WAL gone and rebuilt from a fresh one before
  // streaming (recovery.hpp).
  bool recovered = false;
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
  // Set to run as a resync catch-up instead of the live pipeline. The heartbeat
  // is skipped in that mode: the live pipeline is already keeping the source
  // moving, and a second emitter would only add WAL.
  std::optional<ResyncTarget> resync;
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

// The receive-and-apply loop with the source and sink injected: poll, seal, group
// commit, apply, acknowledge, and the idle path that keeps a quiet source from
// pinning its log. `run_pipeline` builds the real pair and calls this.
//
// Exposed because the loop is where the ordering rules live — apply before
// acknowledge, and never report a position while the source still holds rows — and
// those are worth testing against fakes rather than only against Postgres.
// `stats` is passed in so a caller that already read a watermark (or recovered)
// can seed it.
std::expected<PipelineStats, Error> run_pipeline_loop(source::ISource& source, sink::ISink& sink,
                                                     const PipelineOptions& opts,
                                                     const std::atomic<bool>& stop,
                                                     Position catch_up_target,
                                                     PipelineStats stats);

}  // namespace lb
