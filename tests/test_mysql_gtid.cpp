// GTID sets.
//
// This type answers two questions that decide whether a whole database gets
// re-copied: "where do I resume from" and "is the history I need still on the
// server". `contains_all` is the MySQL analogue of the slot-invalidation check —
// if `gtid_purged` is not fully contained in what the destination has applied, the
// binlogs we need are gone and the only way forward is a resnapshot. So these are
// pure-logic tests in the same spirit as `assess_slot`'s.

#include "lb/mysql/gtid.hpp"

#include <string>

#include "lb_test.hpp"

namespace {

using lb::mysql::GtidSet;

constexpr const char* kA = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
constexpr const char* kB = "5de4ec91-0b4c-11e5-8b5e-000c29a1a2b3";

GtidSet parsed(const std::string& text) {
  auto s = GtidSet::parse(text);
  return s.value_or(GtidSet{});
}

}  // namespace

LB_TEST(gtid_parses_the_forms_mysql_prints) {
  const auto one = GtidSet::parse(std::string(kA) + ":1-5");
  LB_CHECK(one.has_value());
  if (one) {
    LB_CHECK(one->uuid_count() == 1);
    LB_CHECK(one->contains(kA, 1));
    LB_CHECK(one->contains(kA, 5));
    // Half-open internally, so 6 is outside a 1-5 range — an off-by-one here would
    // either skip a transaction or replay one.
    LB_CHECK(!one->contains(kA, 6));
    LB_CHECK(!one->contains(kA, 0));
  }

  // Several intervals, several sources, and a single transaction written bare.
  const auto many = GtidSet::parse(std::string(kA) + ":1-5:8-9," + kB + ":7");
  LB_CHECK(many.has_value());
  if (many) {
    LB_CHECK(many->uuid_count() == 2);
    LB_CHECK(many->contains(kA, 9));
    LB_CHECK(!many->contains(kA, 6));
    LB_CHECK(!many->contains(kA, 7));
    LB_CHECK(many->contains(kB, 7));
    LB_CHECK(!many->contains(kB, 8));
  }

  // MySQL's own rendering of a multi-source set puts a newline after the comma —
  // observed in `GTID_SUBTRACT` output, not guessed — so whitespace has to be
  // tolerated or a set read back from the server would fail to parse.
  const auto wrapped = GtidSet::parse(std::string(kA) + ":1-5,\n" + kB + ":1-2");
  LB_CHECK(wrapped.has_value());
  if (wrapped) LB_CHECK(wrapped->uuid_count() == 2);

  // An empty set is valid and means nothing has executed yet.
  const auto empty = GtidSet::parse("");
  LB_CHECK(empty.has_value());
  if (empty) LB_CHECK(empty->empty());
}

LB_TEST(gtid_rendering_is_compact_and_reparses_to_the_same_set) {
  // Our rendering is the compact form; the server's has newlines. Both must parse to
  // the same set, and ours is what gets handed to COM_BINLOG_DUMP_GTID.
  const auto server_style = GtidSet::parse(std::string(kA) + ":1-5,\n" + kB + ":2");
  LB_CHECK(server_style.has_value());
  if (!server_style) return;
  const auto ours = server_style->to_string();
  LB_CHECK(ours.find('\n') == std::string::npos);
  const auto reparsed = GtidSet::parse(ours);
  LB_CHECK(reparsed.has_value());
  if (reparsed) LB_CHECK(*reparsed == *server_style);
}

LB_TEST(gtid_round_trips_through_its_text_form) {
  for (const std::string& text : {std::string(kA) + ":1-5",
                                 std::string(kA) + ":1-5:8-9",
                                 std::string(kA) + ":7",
                                 std::string(kA) + ":1-5," + kB + ":2-3"}) {
    const auto set = GtidSet::parse(text);
    LB_CHECK(set.has_value());
    if (!set) continue;
    // The text must be byte-identical, because it is handed straight to
    // COM_BINLOG_DUMP_GTID and persisted as the resume position.
    if (set->to_string() != text) {
      std::printf("    '%s' -> '%s'\n", text.c_str(), set->to_string().c_str());
    }
    LB_CHECK(set->to_string() == text);
  }
}

LB_TEST(gtid_coalesces_so_equal_sets_compare_equal) {
  // `1-2:3-4` and `1-4` describe the same transactions, and a resume decision must
  // not depend on which spelling the server happened to use.
  const auto split = parsed(std::string(kA) + ":1-2:3-4");
  const auto joined = parsed(std::string(kA) + ":1-4");
  LB_CHECK(split == joined);
  LB_CHECK(split.to_string() == joined.to_string());
  // Adjacent single transactions collapse too.
  auto built = GtidSet{};
  built.add(kA, 1);
  built.add(kA, 2);
  built.add(kA, 3);
  LB_CHECK(built.to_string() == std::string(kA) + ":1-3");
}

LB_TEST(gtid_rejects_malformed_input_rather_than_dropping_it) {
  // Silently ignoring a bad UUID would resume from a position missing a whole
  // source, which reads as "nothing to catch up on".
  for (const std::string& bad : {std::string("not-a-uuid:1-5"),
                                std::string(kA),                    // no intervals
                                std::string(kA) + ":",              // empty intervals
                                std::string(kA) + ":0",             // transactions start at 1
                                std::string(kA) + ":5-1",           // reversed
                                std::string(kA) + ":x-3",
                                std::string(kA) + ":1-",
                                std::string("3e11fa47-71ca-11e1-9e33-c80aa942956:1")}) {
    const auto set = GtidSet::parse(bad);
    if (set.has_value()) std::printf("    accepted but should not: %s\n", bad.c_str());
    LB_CHECK(!set.has_value());
  }
}

LB_TEST(gtid_uuid_case_does_not_create_a_second_source) {
  // MySQL prints lowercase, but a hand-written config might not, and treating the
  // same server as two sources would resume from the wrong place.
  auto upper = parsed("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5");
  LB_CHECK(upper.uuid_count() == 1);
  LB_CHECK(upper.contains(kA, 3));
  LB_CHECK(upper.to_string() == std::string(kA) + ":1-5");
}

LB_TEST(gtid_containment_is_the_purged_binlog_check) {
  // The real question: is everything the server has purged already applied here?
  // If not, the binlogs needed to continue are gone.
  const auto applied = parsed(std::string(kA) + ":1-100");
  LB_CHECK(applied.contains_all(parsed(std::string(kA) + ":1-50")));
  LB_CHECK(applied.contains_all(parsed(std::string(kA) + ":1-100")));
  LB_CHECK(applied.contains_all(GtidSet{}));  // nothing purged is always fine

  // Purged past what we applied: history is lost.
  LB_CHECK(!applied.contains_all(parsed(std::string(kA) + ":1-101")));
  // A source we have never seen at all.
  LB_CHECK(!applied.contains_all(parsed(std::string(kB) + ":1")));
  // A gap in the middle counts as missing, even though the endpoints are covered.
  const auto gapped = parsed(std::string(kA) + ":1-10:20-30");
  LB_CHECK(!gapped.contains_all(parsed(std::string(kA) + ":1-30")));
  LB_CHECK(gapped.contains_all(parsed(std::string(kA) + ":20-25")));
}

LB_TEST(gtid_difference_names_exactly_what_is_missing) {
  const auto applied = parsed(std::string(kA) + ":1-10");
  const auto purged = parsed(std::string(kA) + ":1-20");
  const auto missing = applied.difference(purged);
  // The report an operator needs: which transactions are gone, not merely that some
  // are.
  LB_CHECK(missing.to_string() == std::string(kA) + ":11-20");
  LB_CHECK(!missing.empty());

  // Nothing missing gives an empty set, which is the "safe to resume" signal.
  LB_CHECK(applied.difference(parsed(std::string(kA) + ":1-5")).empty());
  LB_CHECK(applied.difference(GtidSet{}).empty());

  // A hole in the middle is reported as the hole.
  const auto gapped = parsed(std::string(kA) + ":1-10:20-30");
  LB_CHECK(gapped.difference(parsed(std::string(kA) + ":1-30")).to_string() ==
           std::string(kA) + ":11-19");
}

LB_TEST(gtid_merge_accumulates_across_sources) {
  auto set = parsed(std::string(kA) + ":1-5");
  set.merge(parsed(std::string(kA) + ":6-10"));
  // Adjacent, so it coalesces into one interval.
  LB_CHECK(set.to_string() == std::string(kA) + ":1-10");
  set.merge(parsed(std::string(kB) + ":1-2"));
  LB_CHECK(set.uuid_count() == 2);
  LB_CHECK(set.contains(kB, 2));
  // Merging something already present changes nothing.
  const auto before = set.to_string();
  set.merge(parsed(std::string(kA) + ":3-4"));
  LB_CHECK(set.to_string() == before);
}

LB_TEST(gtid_handles_a_realistic_multi_source_set) {
  // What a set looks like after a failover: two server UUIDs, one with a gap.
  const std::string text = std::string(kA) + ":1-3:5-1000," + kB + ":1-27";
  const auto set = GtidSet::parse(text);
  LB_CHECK(set.has_value());
  if (!set) return;
  LB_CHECK(set->to_string() == text);
  LB_CHECK(set->contains(kA, 999));
  LB_CHECK(!set->contains(kA, 4));  // the gap
  LB_CHECK(set->contains(kB, 27));
  LB_CHECK(!set->contains(kB, 28));
}
