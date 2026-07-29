#include "lb/recon/lag.hpp"

#include <chrono>
#include <thread>

#include "lb/source/ops.hpp"
#include "lb/status.hpp"

namespace lb::recon {

std::expected<PipelinePoint, Error> read_pipeline_point(const Config& cfg) {
  // The same call `status` and the control plane's `/api/pipelines/{id}/status` make,
  // deliberately: there must be exactly one answer to "how far behind is this", and a
  // second implementation would drift from the first the moment either changed.
  auto st = source::ops_for(cfg.source_kind).status(cfg);
  if (!st) return std::unexpected(st.error());

  PipelinePoint p;
  p.source_end = st->current_wal_end.value;
  p.sink_watermark = st->sink_watermark.value;
  p.sink_reachable = st->sink_reachable;
  // Each source's own words. Both fields are set by every source; the typed Postgres
  // ones are not, which is why the text comes from here rather than from a to_string.
  p.source_end_text =
      st->source_end_text.empty() ? st->current_wal_end.to_string() : st->source_end_text;
  p.sink_watermark_text =
      st->sink_watermark_text.empty() ? st->sink_watermark.to_string() : st->sink_watermark_text;
  return p;
}

bool has_pipeline(const Config& cfg, const std::string& left_uri, const std::string& right_uri) {
  // Two bare URIs mean there is no pipeline to ask about — not a broken config. A
  // sink must also be configured, because the watermark is read from the DESTINATION:
  // invariant 1 makes it the sole authority on what has been applied, and the source
  // cannot be asked to speak for it.
  if (!left_uri.empty() && !right_uri.empty()) return false;
  return !cfg.configured_sink().empty();
}

std::expected<LagWait, Error> wait_for_watermark(const Config& cfg, std::uint64_t target,
                                                 int timeout_seconds) {
  LagWait out;
  for (;;) {
    auto p = read_pipeline_point(cfg);
    if (!p) return std::unexpected(p.error());
    out.last = *p;
    if (p->covers(target)) {
      out.caught_up = true;
      return out;
    }
    if (out.waited_seconds >= timeout_seconds) return out;
    std::this_thread::sleep_for(std::chrono::seconds(1));
    ++out.waited_seconds;
  }
}

}  // namespace lb::recon
