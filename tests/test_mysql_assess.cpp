// Can a recorded MySQL position still be resumed from?
//
// This is the analogue of `assess_slot`, and it is the one decision in the MySQL source
// that routes to "throw the destination away and reload". Getting it wrong in one
// direction resnapshots a healthy pipeline; getting it wrong in the other resumes past
// data that no longer exists and reports success.
//
// The direction is the whole test. MySQL requires **gtid_purged ⊆ applied**: the server
// must be able to send everything in `executed - applied`, so what matters is what has
// been purged and NOT yet applied. The plausible-sounding opposite — "did the server
// purge anything we applied" — is benign, because we already have those rows. Writing
// this down as tests is deliberate: I had it backwards in the first draft.

#include <string>

#include "lb/mysql/preflight.hpp"
#include "lb_test.hpp"

namespace {

using lb::mysql::assess_binlog;
using lb::mysql::BinlogHealth;

constexpr const char* kA = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
constexpr const char* kB = "8d4a1b02-91cf-11e4-b3e1-0242ac110002";

std::string g(const char* uuid, const char* intervals) {
  return std::string(uuid) + ":" + intervals;
}

}  // namespace

LB_TEST(assess_binlog_is_healthy_when_nothing_needed_has_been_purged) {
  // Purged 1-10, applied 1-20: everything the server would still have to send (21+) is
  // present. Being behind on transactions we already have is not a problem.
  const auto v = assess_binlog(g(kA, "1-20"), g(kA, "1-50"), g(kA, "1-10"));
  LB_CHECK(v.health == BinlogHealth::ok);
  LB_CHECK(v.reason.empty());
}

LB_TEST(assess_binlog_is_healthy_when_the_purge_exactly_meets_the_watermark) {
  // The boundary that matters: purged ends exactly where applied ends. Nothing unapplied
  // has been purged, so this is usable — an off-by-one here resnapshots a fine pipeline.
  const auto v = assess_binlog(g(kA, "1-20"), g(kA, "1-50"), g(kA, "1-20"));
  LB_CHECK(v.health == BinlogHealth::ok);
}

LB_TEST(assess_binlog_reports_history_lost_when_an_unapplied_transaction_is_purged) {
  // Applied through 20, purged through 25: transactions 21-25 are gone and were never
  // applied. MySQL refuses the dump outright, and the only answer is a fresh load.
  const auto v = assess_binlog(g(kA, "1-20"), g(kA, "1-50"), g(kA, "1-25"));
  LB_CHECK(v.health == BinlogHealth::history_lost);
  // The reason has to name the missing transactions, because an operator's next question
  // is always "how much did I lose".
  LB_CHECK(v.reason.find("21-25") != std::string::npos);
}

LB_TEST(assess_binlog_reports_history_lost_for_a_hole_in_the_middle) {
  // A gap, not a prefix: applied {1-10, 21-30}, and 11-20 has been purged. Comparing
  // only the highest transaction number would call this healthy.
  const auto v = assess_binlog(g(kA, "1-10:21-30"), g(kA, "1-50"), g(kA, "1-20"));
  LB_CHECK(v.health == BinlogHealth::history_lost);
  LB_CHECK(v.reason.find("11-20") != std::string::npos);
}

LB_TEST(assess_binlog_checks_every_source_uuid_not_just_the_first) {
  // After a failover the applied set names several servers. A pipeline fully caught up
  // on A and missing purged transactions from B is not healthy, and looking only at the
  // first uuid would say it was.
  const auto v = assess_binlog(g(kA, "1-20"), g(kA, "1-20") + "," + g(kB, "1-9"),
                               g(kB, "1-5"));
  LB_CHECK(v.health == BinlogHealth::history_lost);
  LB_CHECK(v.reason.find(kB) != std::string::npos);

  // ...and the same shape where B is fully applied is healthy.
  const auto ok = assess_binlog(g(kA, "1-20") + "," + g(kB, "1-9"),
                                g(kA, "1-20") + "," + g(kB, "1-9"), g(kB, "1-5"));
  LB_CHECK(ok.health == BinlogHealth::ok);
}

LB_TEST(assess_binlog_treats_an_empty_position_as_fresh_not_broken) {
  // Nothing applied yet. This must NOT be history_lost: a fresh pipeline would be told
  // to resnapshot before it had ever run.
  const auto v = assess_binlog("", g(kA, "1-50"), g(kA, "1-10"));
  LB_CHECK(v.health == BinlogHealth::fresh);
}

LB_TEST(assess_binlog_refuses_a_position_that_does_not_parse) {
  // A corrupt progress record must fail loudly. Reading it as an empty set would make it
  // "fresh", which replays the entire history as duplicates.
  for (const char* bad : {"not-a-gtid", "3e11fa47:1-5", "uuid:abc"}) {
    const auto v = assess_binlog(bad, g(kA, "1-50"), "");
    LB_CHECK(v.health == BinlogHealth::history_lost);
  }
}

LB_TEST(assess_binlog_detects_a_destination_fed_by_a_different_server) {
  // The applied set claims transactions this server never executed. Resuming would
  // interleave two histories, so this is its own verdict rather than "lost".
  const auto v = assess_binlog(g(kA, "1-20") + "," + g(kB, "1-5"), g(kA, "1-50"), "");
  LB_CHECK(v.health == BinlogHealth::foreign);
  LB_CHECK(v.reason.find(kB) != std::string::npos);
}

LB_TEST(assess_binlog_is_healthy_on_a_server_that_has_purged_nothing) {
  const auto v = assess_binlog(g(kA, "1-20"), g(kA, "1-50"), "");
  LB_CHECK(v.health == BinlogHealth::ok);
}

LB_TEST(assess_binlog_ignores_the_spelling_of_an_interval) {
  // `1-2:3-4` and `1-4` are the same set. A resume decision that depended on which
  // spelling the server happened to use would be a coin flip.
  const auto a = assess_binlog(g(kA, "1-2:3-4"), g(kA, "1-50"), g(kA, "1-4"));
  const auto b = assess_binlog(g(kA, "1-4"), g(kA, "1-50"), g(kA, "1-2:3-4"));
  LB_CHECK(a.health == BinlogHealth::ok);
  LB_CHECK(b.health == BinlogHealth::ok);
}
