// Metric tolerances and result-set comparison.
//
// The interesting cases are the ones where a tolerance must NOT save a
// comparison: a knob that quietly passes anything is worse than no knob, because
// the operator believes they still have the check.

#include "lb/recon/metrics.hpp"

#include "lb_test.hpp"

namespace {

using lb::recon::compare_metric;
using lb::recon::MetricSpec;
using lb::recon::Tolerance;

using Rows = std::vector<std::vector<std::optional<std::string>>>;

Tolerance tol(std::string_view text) {
  auto t = Tolerance::parse(text);
  return t.has_value() ? *t : Tolerance{};
}

}  // namespace

LB_TEST(recon_tolerance_parses_the_three_forms) {
  LB_CHECK(Tolerance::parse("").has_value());
  LB_CHECK(Tolerance::parse("exact").has_value());
  LB_CHECK(Tolerance::parse("tolerance:0.01").has_value());
  LB_CHECK(Tolerance::parse("pct:1.5").has_value());
  // An unrecognised form is a config error, not a silent fall back to exact —
  // which would weaken a check the operator thought they had tightened.
  LB_CHECK(!Tolerance::parse("approximately").has_value());
  LB_CHECK(!Tolerance::parse("tolerence:1").has_value());
}

LB_TEST(recon_exact_tolerance_compares_text) {
  const auto t = tol("exact");
  LB_CHECK(t.agree(std::string("10.5"), std::string("10.5")));
  LB_CHECK(!t.agree(std::string("10.5"), std::string("10.50")));
  LB_CHECK(t.agree(std::nullopt, std::nullopt));
  // NULL against a value is a difference, not a match on "both empty".
  LB_CHECK(!t.agree(std::nullopt, std::string("0")));
}

LB_TEST(recon_absolute_tolerance_bounds_the_difference) {
  const auto t = tol("tolerance:0.01");
  LB_CHECK(t.agree(std::string("100.00"), std::string("100.005")));
  // Exactly on the bound. Both sides are parsed as doubles and 100.01 lands a
  // shade above 100.01, so without relative slack a tolerance set for precisely
  // this case would reject it.
  LB_CHECK(t.agree(std::string("100"), std::string("100.01")));
  LB_CHECK(!t.agree(std::string("100"), std::string("100.02")));
  LB_CHECK(!t.agree(std::string("100"), std::string("200")));
}

LB_TEST(recon_percent_tolerance_scales_with_magnitude) {
  const auto t = tol("pct:1");
  LB_CHECK(t.agree(std::string("1000"), std::string("1005")));   // 0.5%
  LB_CHECK(!t.agree(std::string("1000"), std::string("1020")));  // 2%
  // The same absolute gap at a smaller magnitude is a bigger percentage.
  LB_CHECK(!t.agree(std::string("10"), std::string("10.5")));
  LB_CHECK(t.agree(std::string("0"), std::string("0")));
}

LB_TEST(recon_tolerance_cannot_rescue_a_non_numeric_pair) {
  // A tolerance on text has no meaning, and treating it as "close enough" would
  // pass any two strings at all.
  const auto t = tol("tolerance:100");
  LB_CHECK(!t.agree(std::string("alpha"), std::string("beta")));
  LB_CHECK(t.agree(std::string("alpha"), std::string("alpha")));
}

LB_TEST(recon_single_value_metric_uses_the_tolerance) {
  MetricSpec s;
  s.name = "sum";
  s.tolerance = tol("tolerance:1");
  const auto r = compare_metric(s, Rows{{{"100"}}}, Rows{{{"100.5"}}}, 10);
  LB_CHECK(r.ran);
  LB_CHECK(r.agreed);
  LB_CHECK(r.left == std::optional<std::string>("100"));
  LB_CHECK(r.right == std::optional<std::string>("100.5"));

  const auto r2 = compare_metric(s, Rows{{{"100"}}}, Rows{{{"200"}}}, 10);
  LB_CHECK(!r2.agreed);
}

LB_TEST(recon_result_set_comparison_ignores_row_order) {
  // Two engines are free to return a GROUP BY in different orders, and that is
  // not a difference in the data — so the comparison sorts locally rather than
  // demanding the caller's query carry an ORDER BY.
  MetricSpec s;
  s.name = "by_day";
  const Rows l{{{"a"}, {"1"}}, {{"b"}, {"2"}}};
  const Rows r{{{"b"}, {"2"}}, {{"a"}, {"1"}}};
  const auto out = compare_metric(s, l, r, 10);
  LB_CHECK(out.agreed);
  LB_CHECK(out.differing_rows.empty());
}

LB_TEST(recon_result_set_comparison_names_the_rows_that_differ) {
  MetricSpec s;
  s.name = "by_day";
  const Rows l{{{"a"}, {"1"}}, {{"b"}, {"2"}}};
  const Rows r{{{"a"}, {"1"}}, {{"c"}, {"3"}}};
  const auto out = compare_metric(s, l, r, 10);
  LB_CHECK(!out.agreed);
  LB_CHECK(out.differing_rows.size() == 2);  // b only left, c only right
  LB_CHECK(out.left_rows == 2 && out.right_rows == 2);
}

LB_TEST(recon_result_set_comparison_bounds_what_it_materialises) {
  MetricSpec s;
  Rows l, r;
  for (int i = 0; i < 100; ++i) l.push_back({{std::to_string(i)}});
  const auto out = compare_metric(s, l, r, 3);
  LB_CHECK(!out.agreed);
  LB_CHECK(out.differing_rows.size() == 3);
  LB_CHECK(out.left_rows == 100);  // counted in full even though only 3 are shown
}

LB_TEST(recon_result_set_distinguishes_null_from_the_empty_string) {
  MetricSpec s;
  const Rows l{{{std::nullopt}, {"1"}}};
  const Rows r{{{std::string("")}, {"1"}}};
  const auto out = compare_metric(s, l, r, 10);
  LB_CHECK(!out.agreed);
}
