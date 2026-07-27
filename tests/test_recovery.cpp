#include "lb/recovery.hpp"

#include <string>

#include "lb_test.hpp"

// assess_slot decides whether an entire database gets re-copied, so every branch
// is worth pinning down — including, especially, the ones that must NOT fire.

namespace {

lb::SlotFacts healthy(std::uint64_t confirmed_flush) {
  return {.exists = true,
          .wal_status = "reserved",
          .invalidation_reason = "",
          .confirmed_flush = lb::Lsn{confirmed_flush}};
}

}  // namespace

LB_TEST(assess_slot_says_fresh_when_nothing_has_been_applied) {
  // A first run has no watermark, so no amount of missing WAL is a problem yet —
  // the snapshot path owns this case and seeds the watermark itself. Getting this
  // wrong would make every brand-new pipeline "recover" before it ever ran.
  const auto verdict = lb::assess_slot("s", lb::SlotFacts{}, lb::Lsn{0});
  LB_CHECK(verdict.health == lb::SlotHealth::fresh);

  // Even a slot that exists and looks lost is irrelevant with nothing applied.
  lb::SlotFacts lost{.exists = true, .wal_status = "lost", .invalidation_reason = "wal_removed"};
  LB_CHECK(lb::assess_slot("s", lost, lb::Lsn{0}).health == lb::SlotHealth::fresh);
}

LB_TEST(assess_slot_is_ok_for_a_slot_behind_the_watermark) {
  // The normal steady state: the slot's confirmed_flush trails the destination,
  // because we only ever report a position the destination already recorded.
  const auto verdict = lb::assess_slot("s", healthy(0x1000), lb::Lsn{0x2000});
  LB_CHECK(verdict.health == lb::SlotHealth::ok);
  LB_CHECK(verdict.reason.empty());

  // Equal is the other normal case — straight after a snapshot seeds the
  // watermark from the slot's consistent point.
  LB_CHECK(lb::assess_slot("s", healthy(0x2000), lb::Lsn{0x2000}).health == lb::SlotHealth::ok);
}

LB_TEST(assess_slot_catches_a_vanished_slot) {
  // The dangerous one: ensure_slot would create a fresh slot and resume from the
  // old watermark, which START_REPLICATION clamps forward — skipping everything
  // in between without a word.
  const auto verdict = lb::assess_slot("lightbytes_main", lb::SlotFacts{}, lb::Lsn{0x2000});
  LB_CHECK(verdict.health == lb::SlotHealth::invalidated);
  LB_CHECK(verdict.reason.find("lightbytes_main") != std::string::npos);
  LB_CHECK(verdict.reason.find("no longer exists") != std::string::npos);
}

LB_TEST(assess_slot_catches_postgres_declaring_it_lost) {
  lb::SlotFacts lost = healthy(0x1000);
  lost.wal_status = "lost";
  const auto verdict = lb::assess_slot("s", lost, lb::Lsn{0x2000});
  LB_CHECK(verdict.health == lb::SlotHealth::invalidated);
  LB_CHECK(verdict.reason.find("wal_status=lost") != std::string::npos);

  // PG16+ also names a reason, and it belongs in the message.
  lost.invalidation_reason = "wal_removed";
  const auto named = lb::assess_slot("s", lost, lb::Lsn{0x2000});
  LB_CHECK(named.health == lb::SlotHealth::invalidated);
  LB_CHECK(named.reason.find("wal_removed") != std::string::npos);

  // A reason without 'lost' (PG16+ reports some invalidations that way) still
  // counts.
  lb::SlotFacts reason_only = healthy(0x1000);
  reason_only.invalidation_reason = "rows_removed";
  const auto only = lb::assess_slot("s", reason_only, lb::Lsn{0x2000});
  LB_CHECK(only.health == lb::SlotHealth::invalidated);
  LB_CHECK(only.reason.find("rows_removed") != std::string::npos);
}

LB_TEST(assess_slot_catches_a_slot_someone_else_moved) {
  // A slot dropped and recreated under the same name, or advanced by hand, sits
  // ahead of the watermark. Resuming would clamp us over the gap.
  const auto verdict = lb::assess_slot("s", healthy(0x9000), lb::Lsn{0x2000});
  LB_CHECK(verdict.health == lb::SlotHealth::invalidated);
  LB_CHECK(verdict.reason.find("ahead of the destination watermark") != std::string::npos);
}

LB_TEST(invalidation_reason_expr_tracks_where_the_column_actually_lives) {
  // Asking for a column the server does not have errors outright — it does not
  // degrade — so this is not a cosmetic version check. `status` had it gated at
  // PG16 and was broken on PG16 for exactly as long as no rig ran `status`.
  LB_CHECK(lb::invalidation_reason_expr(170000).find("invalidation_reason") !=
           std::string::npos);
  LB_CHECK(lb::invalidation_reason_expr(170004).find("invalidation_reason") !=
           std::string::npos);

  // PG16 has `conflicting` and no invalidation_reason at all.
  const auto pg16 = lb::invalidation_reason_expr(160000);
  LB_CHECK(pg16.find("conflicting") != std::string::npos);
  LB_CHECK(pg16.find("invalidation_reason") == std::string::npos);

  // PG13-15 have neither; wal_status = 'lost' is the whole story there.
  for (const int v : {130000, 140000, 150000, 159999}) {
    const auto expr = lb::invalidation_reason_expr(v);
    LB_CHECK(expr.find("invalidation_reason") == std::string::npos);
    LB_CHECK(expr.find("conflicting") == std::string::npos);
  }
}

LB_TEST(assess_slot_tolerates_the_states_that_are_merely_worrying) {
  // 'extended' and 'unreserved' mean the slot is running out of headroom, which
  // `doctor` shouts about — but the WAL is still there and streaming can carry
  // on. Treating either as invalidated would re-copy a database that only needed
  // to catch up.
  for (const char* status : {"extended", "unreserved"}) {
    lb::SlotFacts facts = healthy(0x1000);
    facts.wal_status = status;
    const auto verdict = lb::assess_slot("s", facts, lb::Lsn{0x2000});
    LB_CHECK(verdict.health == lb::SlotHealth::ok);
  }
}
