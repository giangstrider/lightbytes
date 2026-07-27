#include "lb/lsn.hpp"

#include "lb_test.hpp"

LB_TEST(lsn_parse_basic) {
  const auto lsn = lb::Lsn::parse("0/16B374");
  LB_CHECK(lsn.has_value());
  LB_CHECK(lsn->value == 0x16B374u);
}

LB_TEST(lsn_parse_high_half) {
  const auto lsn = lb::Lsn::parse("1A/2B");
  LB_CHECK(lsn.has_value());
  LB_CHECK(lsn->value == ((0x1Aull << 32) | 0x2Bull));
}

LB_TEST(lsn_roundtrip) {
  for (const char* text : {"0/0", "0/16B374", "1A/2B", "FFFFFFFF/FFFFFFFF"}) {
    const auto lsn = lb::Lsn::parse(text);
    LB_CHECK(lsn.has_value());
    LB_CHECK(lsn->to_string() == text);
  }
}

LB_TEST(lsn_parse_rejects_garbage) {
  LB_CHECK(!lb::Lsn::parse("").has_value());
  LB_CHECK(!lb::Lsn::parse("16B374").has_value());
  LB_CHECK(!lb::Lsn::parse("/16B374").has_value());
  LB_CHECK(!lb::Lsn::parse("0/").has_value());
  LB_CHECK(!lb::Lsn::parse("G/0").has_value());
  LB_CHECK(!lb::Lsn::parse("0/16B374Z").has_value());
  LB_CHECK(!lb::Lsn::parse("123456789/0").has_value());  // >8 hex digits
}

LB_TEST(lsn_ordering) {
  const auto a = lb::Lsn::parse("0/1").value();
  const auto b = lb::Lsn::parse("0/2").value();
  const auto c = lb::Lsn::parse("1/0").value();
  LB_CHECK(a < b);
  LB_CHECK(b < c);
  LB_CHECK(a == lb::Lsn::parse("0/1").value());
}
