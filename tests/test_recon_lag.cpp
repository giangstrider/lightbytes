// Comparing against a live pipeline (DESIGN §17.7).
//
// The rules here are small and the consequences are not. A destination that is
// legitimately behind produces the same first pass as one that is wrong, so
// everything depends on WHICH claim the report is allowed to make and on what
// evidence. Getting that backwards is the false positive that gets a
// reconciliation tool muted (DESIGN §15 risk 7), or — worse — the false negative
// that reports real drift as "just lag" and closes the alert.
//
// What a rig proves instead: that a genuinely lagging pipeline resolves and a
// genuinely damaged one does not. These pin the decisions that hold in both.

#include "lb/recon/lag.hpp"
#include "lb/recon/report.hpp"

#include "lb_test.hpp"

namespace {

using lb::Config;
using lb::recon::has_pipeline;
using lb::recon::PipelinePoint;
using lb::recon::RecheckOutcome;

PipelinePoint point(std::uint64_t source_end, std::uint64_t watermark, bool reachable = true) {
  PipelinePoint p;
  p.source_end = source_end;
  p.sink_watermark = watermark;
  p.sink_reachable = reachable;
  return p;
}

LB_TEST(coverage_is_at_or_past_the_target_not_merely_close) {
  // "Everything that existed at scan start is applied" is `>=`, and the
  // boundary is the whole question: at exactly the target the destination has
  // it, one byte short it does not.
  LB_CHECK(point(500, 500).covers(500));
  LB_CHECK(point(500, 501).covers(500));
  LB_CHECK(!point(500, 499).covers(500));
}

LB_TEST(an_unreachable_sink_never_counts_as_caught_up) {
  // The watermark field is whatever the last read left behind. Treating a stale
  // number from an unreachable destination as coverage would let `--at-rest`
  // proceed against a sink nobody can see, and then report its differences as
  // drift.
  LB_CHECK(!point(500, 9999, /*reachable=*/false).covers(500));
}

LB_TEST(two_bare_uris_are_not_a_pipeline) {
  Config cfg;
  // Recon against two URIs is a supported, common way to run it — there is
  // simply no sink to read a watermark from, and the flags that need one must
  // refuse by name rather than silently doing nothing.
  LB_CHECK(!has_pipeline(cfg, "postgres://a/db", "parquet:///x.parquet"));
  // One URI still leaves the other side resolved from the config.
  LB_CHECK(!has_pipeline(cfg, "postgres://a/db", ""));
}

LB_TEST(a_pipeline_needs_a_configured_sink_not_just_a_config) {
  Config cfg;
  // No sink: the watermark is read from the DESTINATION, because invariant 1
  // makes it the sole authority on what has been applied. A source alone cannot
  // answer for it.
  LB_CHECK(!has_pipeline(cfg, "", ""));
  cfg.sink_postgres = lb::SinkPostgres{};
  LB_CHECK(has_pipeline(cfg, "", ""));
  // …and it is still not a pipeline once both endpoints are given explicitly.
  LB_CHECK(!has_pipeline(cfg, "postgres://a/db", "postgres://b/db"));
}

LB_TEST(a_resolved_difference_is_only_called_lag_when_the_watermark_was_watched) {
  // The distinction the watermark wait exists for. `--recheck` sleeps for a
  // guessed number of seconds; that a difference went away in the meantime says
  // nothing about why. Only having observed the destination reach the scan-start
  // position licenses "replication lag", and the report must not make the
  // stronger claim on the weaker evidence.
  lb::recon::CompareStats stats;
  stats.matched_differing = 3;
  lb::recon::SchemaDiff diff;
  const std::vector<std::string> cols{"amount"};

  const auto confirmed =
      lb::recon::render_compare(stats, diff, "L", "R", true, cols, {},
                                RecheckOutcome{.rechecked = 3, .still_differing = 1,
                                               .watermark_confirmed = true});
  LB_CHECK(confirmed.find("transient (replication lag)") != std::string::npos);
  LB_CHECK(confirmed.find("drift") != std::string::npos);

  const auto timed =
      lb::recon::render_compare(stats, diff, "L", "R", true, cols, {},
                                RecheckOutcome{.rechecked = 3, .still_differing = 1,
                                               .watermark_confirmed = false});
  // And the qualifier has to survive the case where NOTHING resolved: that is
  // when there is no "resolved" line to hang it on, and it is exactly when an
  // operator is deciding whether to believe a drift verdict.
  const auto timed_none =
      lb::recon::render_compare(stats, diff, "L", "R", true, cols, {},
                                RecheckOutcome{.rechecked = 1, .still_differing = 1,
                                               .watermark_confirmed = false});
  LB_CHECK(timed_none.find("NOT a watermark wait") != std::string::npos);
  // The weaker wording, and specifically NOT the phrase that would let an
  // operator close the alert.
  LB_CHECK(timed.find("transient (replication lag)") == std::string::npos);
  LB_CHECK(timed.find("NOT a watermark wait") != std::string::npos);
}

LB_TEST(the_json_payload_carries_what_the_numbers_mean) {
  // A consumer alerting on `still_differing` has to know whether "resolved" was
  // a proof or a timer, so the flag travels with the counts rather than only
  // appearing in the prose.
  lb::recon::CompareStats stats;
  stats.matched_differing = 2;
  lb::recon::SchemaDiff diff;
  const auto out =
      lb::recon::render_compare_json(stats, diff, "L", "R", true, {"amount"}, {},
                                     RecheckOutcome{.rechecked = 2, .still_differing = 0,
                                                    .watermark_confirmed = true});
  LB_CHECK(out.find("\"watermark_confirmed\": true") != std::string::npos);
  LB_CHECK(out.find("\"still_differing\": 0") != std::string::npos);
}

}  // namespace
