// The external merge sort, and the paging rule for a non-unique key.
//
// Both exist for cases that only appear at scale or with duplicates, which is
// exactly where a rig is least likely to reach them — so they are pinned here.

#include "lb/recon/spill.hpp"

#include <set>

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::ColumnInfo;
using lb::recon::DigestRow;
using lb::recon::keyless_key_column;
using lb::recon::SortedSpiller;

ColumnInfo int_key() {
  ColumnInfo c;
  c.name = "id";
  c.logical = LogicalType{LogicalKind::int64, 0, 0};
  c.native_type = "bigint";
  return c;
}

std::vector<DigestRow> drain(std::unique_ptr<SortedSpiller> s) {
  auto cursor = s->finish();
  std::vector<DigestRow> out;
  if (!cursor) return out;
  while (true) {
    auto r = (*cursor)->next();
    if (!r || !r->has_value()) break;
    out.push_back(**r);
  }
  return out;
}

// A deterministic shuffle, so a failure is reproducible. Math::random is not
// available and would make this untrustworthy anyway.
std::vector<int> scrambled(int n) {
  std::vector<int> v;
  for (int i = 0; i < n; ++i) v.push_back((i * 7919) % n);
  return v;
}

}  // namespace

LB_TEST(spill_sorts_without_ever_spilling_when_it_fits) {
  auto s = SortedSpiller::create({int_key()}, 1u << 20, "");
  LB_CHECK(s.has_value());
  for (const int i : scrambled(200)) {
    LB_CHECK((*s)->add(DigestRow{{std::to_string(i)}, "d" + std::to_string(i)}).has_value());
  }
  LB_CHECK((*s)->runs_spilled() == 0);
  LB_CHECK((*s)->rows() == 200);
  const auto out = drain(std::move(*s));
  LB_CHECK(out.size() == 200);
  for (std::size_t i = 0; i < out.size(); ++i) {
    LB_CHECK(out[i].key.at(0) == std::to_string(i));  // numeric order, not lexical
  }
}

LB_TEST(spill_produces_the_same_order_once_it_has_spilled) {
  // A tiny budget forces many runs, so the k-way merge is what is being tested
  // rather than the in-memory sort.
  auto s = SortedSpiller::create({int_key()}, 64, "");
  LB_CHECK(s.has_value());
  for (const int i : scrambled(500)) {
    LB_CHECK((*s)->add(DigestRow{{std::to_string(i)}, "d" + std::to_string(i)}).has_value());
  }
  LB_CHECK((*s)->runs_spilled() > 1);
  const auto out = drain(std::move(*s));
  LB_CHECK(out.size() == 500);
  for (std::size_t i = 0; i < out.size(); ++i) {
    LB_CHECK(out[i].key.at(0) == std::to_string(i));
    LB_CHECK(out[i].row_digest == "d" + std::to_string(i));  // the payload rode along
  }
}

LB_TEST(spill_round_trips_awkward_bytes) {
  // The run format is length-prefixed for the same reason the canonical row form
  // is: a delimiter would need escaping, and these are exactly the bytes that
  // break a delimited one.
  auto s = SortedSpiller::create({keyless_key_column()}, 32, "");
  LB_CHECK(s.has_value());
  const std::vector<std::string> keys = {"a\tb", "c\nd", std::string("e\0f", 3), "", "gh"};
  for (const auto& k : keys) {
    LB_CHECK((*s)->add(DigestRow{{k}, k}).has_value());
  }
  const auto out = drain(std::move(*s));
  LB_CHECK(out.size() == keys.size());
  std::set<std::string> seen;
  for (const auto& r : out) {
    seen.insert(r.key.at(0));
    LB_CHECK(r.key.at(0) == r.row_digest);
  }
  for (const auto& k : keys) LB_CHECK(seen.count(k) == 1);
}

LB_TEST(spill_keeps_every_duplicate) {
  // A keyless comparison is a multiset comparison, so duplicates are the data,
  // not noise. Losing one would silently make two different tables agree.
  auto s = SortedSpiller::create({keyless_key_column()}, 48, "");
  LB_CHECK(s.has_value());
  for (int i = 0; i < 100; ++i) {
    LB_CHECK((*s)->add(DigestRow{{"same"}, "same"}).has_value());
  }
  LB_CHECK((*s)->rows() == 100);
  const auto out = drain(std::move(*s));
  LB_CHECK(out.size() == 100);
}

LB_TEST(spill_handles_an_empty_input) {
  auto s = SortedSpiller::create({int_key()}, 1024, "");
  LB_CHECK(s.has_value());
  LB_CHECK(drain(std::move(*s)).empty());
}
