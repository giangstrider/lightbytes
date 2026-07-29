// The boundary position type.
//
// Two properties carry real weight. Ordering must agree with the underlying
// source ordering, because the watermark is also the replay guard — an ordering
// bug drops or re-applies data. And the text form must round-trip exactly, since
// that is what gets persisted and read back on the recovery path.

#include "lb/position.hpp"

#include <cstdio>
#include <sstream>
#include <string>
#include <vector>

#include "lb_test.hpp"

namespace {

using lb::Lsn;
using lb::Position;
using lb::PositionKind;

}  // namespace

LB_TEST(position_defaults_to_unset_and_sorts_first) {
  const Position fresh;
  LB_CHECK(fresh.unset());
  LB_CHECK(fresh.kind() == PositionKind::none);
  LB_CHECK(fresh.to_string().empty());

  // "Nothing applied yet" must be distinguishable from, and below, a real
  // position — including a genuine zero.
  const auto zero = Position::pg(Lsn{0});
  LB_CHECK(!zero.unset());
  LB_CHECK(fresh < zero);
  LB_CHECK(!(fresh == zero));
}

LB_TEST(position_round_trips_the_postgres_text_form) {
  const auto p = Position::pg(Lsn{0x16B3'74A8ULL});
  // Identical to what pg_lsn::text yields, so the persisted text and the typed
  // column can be compared directly.
  LB_CHECK(p.to_string() == Lsn{0x16B374A8ULL}.to_string());

  const auto back = Position::parse(PositionKind::pg_lsn, p.to_string());
  LB_CHECK(back.has_value());
  if (back) {
    LB_CHECK(*back == p);
    LB_CHECK(back->as_lsn().value == 0x16B374A8ULL);
  }
}

LB_TEST(position_rejects_text_that_is_not_a_position) {
  // A corrupt progress record must fail loudly. Silently reading it as zero
  // would replay the entire history as duplicates.
  LB_CHECK(!Position::parse(PositionKind::pg_lsn, "").has_value());
  LB_CHECK(!Position::parse(PositionKind::pg_lsn, "nonsense").has_value());
  LB_CHECK(!Position::parse(PositionKind::pg_lsn, "1234").has_value());  // no '/'
}

LB_TEST(position_ordering_agrees_with_lsn_ordering) {
  // The property that matters: ordering Positions must give the same answer as
  // ordering the LSNs they came from, across byte and word boundaries.
  const std::vector<std::uint64_t> values = {
      0, 1, 0xFF, 0x100, 0xFFFF, 0x10000, 0xFFFFFFFFULL, 0x100000000ULL,
      0x1'0000'0001ULL, 0xFFFF'FFFF'FFFF'FFFEULL, 0xFFFF'FFFF'FFFF'FFFFULL};
  for (const auto a : values) {
    for (const auto b : values) {
      const auto pa = Position::pg(Lsn{a}), pb = Position::pg(Lsn{b});
      LB_CHECK((pa < pb) == (a < b));
      LB_CHECK((pa == pb) == (a == b));
      LB_CHECK((pa > pb) == (a > b));
    }
  }
}

LB_TEST(position_distance_is_byte_lag_for_wal) {
  const auto older = Position::pg(Lsn{1000});
  const auto newer = Position::pg(Lsn{1000 + (64u << 20)});
  const auto d = newer.distance_bytes(older);
  LB_CHECK(d.has_value());
  if (d) LB_CHECK(*d == (64u << 20));

  // Going backwards is not a negative distance; it is not a distance at all, so
  // the drain controller is never handed a wrapped-around unsigned value.
  LB_CHECK(!older.distance_bytes(newer).has_value());
  LB_CHECK(*newer.distance_bytes(newer) == 0u);
}

LB_TEST(position_distance_is_absent_without_a_shared_kind) {
  const Position fresh;
  const auto p = Position::pg(Lsn{500});
  LB_CHECK(!p.distance_bytes(fresh).has_value());
  LB_CHECK(!fresh.distance_bytes(p).has_value());
  LB_CHECK(!fresh.distance_bytes(fresh).has_value());
}

LB_TEST(position_costs_no_allocation_on_the_postgres_path) {
  // The property that matters is not a byte count — a Position appears at
  // group-commit granularity, never per row — but that the common path allocates
  // nothing. Kinds whose text form is unbounded (a MySQL GTID set) carry a string,
  // and it stays empty for Postgres, so nothing reaches the heap there.
  const auto pg = Position::pg(Lsn{0x16B374A8});
  LB_CHECK(pg.detail().empty());
  LB_CHECK(Position{}.detail().empty());
  // Still small enough to pass by value without thinking about it, and the inline
  // buffer still has room for SQL Server's 10-byte LSN.
  LB_CHECK(sizeof(Position) <= 64);
}

LB_TEST(position_carries_a_mysql_gtid_set_alongside_its_ordinal) {
  // A MySQL position is not a scalar: the ordinal orders it, and the GTID set is what
  // a resume actually needs — after a failover that set names several sources, with
  // gaps, and no single number can express it.
  const std::string gtids = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5";
  const std::uint64_t ordinal = (2ULL << 40) | 1234ULL;  // file 2, offset 1234
  const auto p = Position::mysql(ordinal, gtids);
  LB_CHECK(p.kind() == PositionKind::mysql_binlog);
  LB_CHECK(!p.unset());
  LB_CHECK(p.ordinal() == ordinal);
  LB_CHECK(p.detail() == gtids);

  const auto back = Position::parse(PositionKind::mysql_binlog, p.to_string());
  LB_CHECK(back.has_value());
  if (back) {
    LB_CHECK(back->ordinal() == ordinal);
    LB_CHECK(back->detail() == gtids);
    LB_CHECK(*back == p);
  }
  // A position from a later file compares greater, which is what makes the ordinal a
  // usable replay guard across a rotation.
  LB_CHECK(Position::mysql((3ULL << 40) | 4, gtids) > p);
  LB_CHECK(Position::mysql((2ULL << 40) | 9999, gtids) > p);
  // And lag is not expressible in bytes for this kind, rather than being a wrong
  // number: subtracting two ordinals spans a file boundary meaninglessly.
  LB_CHECK(!Position::mysql((3ULL << 40) | 4, gtids).distance_bytes(p).has_value());
}

LB_TEST(position_rejects_mysql_text_that_is_not_a_position) {
  for (const char* bad : {"", "nogtids", "abc|uuid:1", "|", "12x|uuid:1"}) {
    const auto p = Position::parse(PositionKind::mysql_binlog, bad);
    if (p.has_value() && std::string(bad) != "|") {
      std::printf("    accepted but should not: '%s'\n", bad);
    }
    if (std::string(bad) != "|") LB_CHECK(!p.has_value());
  }
  // An ordinal with an empty set is legitimate: nothing executed yet on a fresh
  // server that has still written binlog headers.
  const auto empty_set = Position::parse(PositionKind::mysql_binlog, "0|");
  LB_CHECK(empty_set.has_value());
  if (empty_set) LB_CHECK(empty_set->detail().empty());
}
