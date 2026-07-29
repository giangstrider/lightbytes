#pragma once

#include <cstdint>
#include <expected>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"

// Comparing against a live pipeline (DESIGN §17.7).
//
// A destination that is legitimately behind reports differences that are not drift, and
// a tool that cannot tell those apart gets muted within a week — DESIGN §15 risk 7, the
// failure mode this whole product axis is most exposed to.
//
// R2 shipped `--recheck`: a second look after an arbitrary sleep. That is weaker than
// what §17.7 describes, and its weakness is specific — the sleep is a guess. Sleep too
// little and real lag reads as drift; sleep too long and it is dead time. What is here
// instead is the actual condition:
//
//     the sink's watermark must reach the source position observed when the scan began.
//
// Everything that existed at scan start is then durably applied, by invariant 1, so any
// difference that survives is drift rather than lag. Nothing else — not elapsed time,
// not a lag byte count, not "it looks quiet" — licenses that conclusion.
//
// Both need the PIPELINE, not just two endpoints: reading a sink's watermark means
// knowing which sink and which pipeline id. Recon deliberately also runs against two
// bare URIs with no pipeline at all, and there the honest answer is to refuse by name
// rather than to silently do nothing.
namespace lb::recon {

// What the pipeline looked like at one instant. Both fields come from ONE status read,
// so they are in one position space by construction — which is the only reason
// comparing them is safe. A `Lsn` here is a Postgres LSN for a Postgres source and a
// packed binlog ordinal for MySQL, and the two must never meet.
struct PipelinePoint {
  std::uint64_t source_end = 0;
  std::uint64_t sink_watermark = 0;
  bool sink_reachable = false;
  // Rendered in the source's own vocabulary, for the report. A binlog is not a slot.
  std::string source_end_text;
  std::string sink_watermark_text;

  // The destination has durably applied everything that existed at `target`.
  bool covers(std::uint64_t target) const { return sink_reachable && sink_watermark >= target; }
};

// Reads the pipeline live, on the request. Never cached: a stale watermark is worse
// than none, because it is a number a human will believe.
std::expected<PipelinePoint, Error> read_pipeline_point(const Config& cfg);

// Whether this invocation can see a pipeline at all. False when recon was given two
// bare URIs, which is a supported and common way to run it.
bool has_pipeline(const Config& cfg, const std::string& left_uri, const std::string& right_uri);

// Waits for the sink watermark to reach `target`, polling every second. Returns whether
// it got there; a timeout is not an error, it is an answer that has to be reported as
// one — "still behind after 60s" and "caught up" lead to different verdicts and neither
// is a failure of the tool.
struct LagWait {
  bool caught_up = false;
  int waited_seconds = 0;
  PipelinePoint last;
};
std::expected<LagWait, Error> wait_for_watermark(const Config& cfg, std::uint64_t target,
                                                 int timeout_seconds);

}  // namespace lb::recon
