// The scan plan, the key comparator and the merge join.
//
// These are the parts that decide whether two streams line up at all. The rigs
// prove that three engines agree about *rendering*; this file pins the ordering
// contract, which a rig can only observe indirectly — a merge join that walks
// past every row still produces a plausible-looking report.

#include "lb/recon/compare.hpp"
#include "lb/recon/scan.hpp"

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::build_fetch_sql;
using lb::recon::build_scan_sql;
using lb::recon::ColumnInfo;
using lb::recon::compare_keys;
using lb::recon::compare_numeric_text;
using lb::recon::DigestRow;
using lb::recon::EndpointKind;
using lb::recon::IDigestCursor;
using lb::recon::key_column_usable;
using lb::recon::merge_compare;
using lb::recon::ScanPlan;

ColumnInfo col(std::string name, LogicalKind kind, std::string native = "x") {
  ColumnInfo c;
  c.name = std::move(name);
  c.logical = LogicalType{kind, 0, 0};
  c.native_type = std::move(native);
  return c;
}

// A cursor over a fixed list, so the join can be tested without a server. That
// is the point: a rig sees only the outcome and cannot tell a correct traversal
// from a lucky one.
class FakeCursor final : public IDigestCursor {
 public:
  explicit FakeCursor(std::vector<DigestRow> rows) : rows_(std::move(rows)) {}
  std::expected<std::optional<DigestRow>, lb::Error> next() override {
    if (at_ >= rows_.size()) return std::nullopt;
    return rows_[at_++];
  }

 private:
  std::vector<DigestRow> rows_;
  std::size_t at_ = 0;
};

DigestRow row(std::string key, std::string digest = "d") {
  return DigestRow{{std::move(key)}, std::move(digest)};
}

ScanPlan plan_for(EndpointKind engine) {
  (void)engine;
  ScanPlan p;
  p.relation = {"public", "orders"};
  p.key_columns = {col("id", LogicalKind::int64, "bigint")};
  p.value_columns = {col("amount", LogicalKind::decimal, "numeric(12,2)")};
  return p;
}

}  // namespace

// --- the numeric comparator --------------------------------------------------

LB_TEST(recon_numeric_text_orders_by_magnitude_not_lexically) {
  // The whole reason a kind-aware comparator exists: an engine orders 9 before
  // 109 and a byte comparison does the opposite.
  LB_CHECK(compare_numeric_text("9", "109") < 0);
  LB_CHECK(compare_numeric_text("109", "9") > 0);
  LB_CHECK(compare_numeric_text("11", "109") < 0);
  LB_CHECK(compare_numeric_text("2", "10") < 0);
}

LB_TEST(recon_numeric_text_handles_sign_and_fraction) {
  LB_CHECK(compare_numeric_text("-5", "3") < 0);
  LB_CHECK(compare_numeric_text("-5", "-3") < 0);
  LB_CHECK(compare_numeric_text("-100", "-99") < 0);
  LB_CHECK(compare_numeric_text("1.5", "1.25") > 0);
  LB_CHECK(compare_numeric_text("1.5", "1.50") == 0);
  LB_CHECK(compare_numeric_text("1", "1.0") == 0);
  LB_CHECK(compare_numeric_text("0", "0") == 0);
  LB_CHECK(compare_numeric_text("0", "-0") == 0);
}

LB_TEST(recon_key_comparator_picks_the_rule_per_kind) {
  const std::vector<ColumnInfo> numeric = {col("id", LogicalKind::int64)};
  LB_CHECK(compare_keys(numeric, {"9"}, {"109"}) < 0);
  // Text is byte-ordered, which is what `COLLATE "C"` gives the engine.
  const std::vector<ColumnInfo> text = {col("sku", LogicalKind::string)};
  LB_CHECK(compare_keys(text, {"9"}, {"109"}) > 0);
  LB_CHECK(compare_keys(text, {"A"}, {"a"}) < 0);
  // ISO timestamps order lexically, which is the whole reason for that form.
  const std::vector<ColumnInfo> ts = {col("at", LogicalKind::timestamp)};
  LB_CHECK(compare_keys(ts, {"2026-01-02 00:00:00"}, {"2026-01-10 00:00:00"}) < 0);
}

LB_TEST(recon_composite_key_compares_left_to_right) {
  const std::vector<ColumnInfo> k = {col("tenant", LogicalKind::string),
                                     col("id", LogicalKind::int64)};
  LB_CHECK(compare_keys(k, {"acme", "9"}, {"acme", "109"}) < 0);
  LB_CHECK(compare_keys(k, {"acme", "999"}, {"beta", "1"}) < 0);
  LB_CHECK(compare_keys(k, {"acme", "5"}, {"acme", "5"}) == 0);
}

// --- the SQL -----------------------------------------------------------------

LB_TEST(recon_scan_sql_aliases_every_selected_expression) {
  // `SELECT id::text … ORDER BY id` resolves `id` to the OUTPUT column on all
  // three engines, so the scan comes back in lexical order while the comparator
  // uses numeric order — every row missing on both sides. The alias is what
  // stops the output column from shadowing the real one.
  auto sql = build_scan_sql(EndpointKind::postgres, plan_for(EndpointKind::postgres), {}, 100);
  LB_CHECK(sql.has_value());
  LB_CHECK(sql->find(" AS lb_k0") != std::string::npos);
  LB_CHECK(sql->find(" AS lb_digest") != std::string::npos);
  // And the ORDER BY names the column, not the alias.
  LB_CHECK(sql->find("ORDER BY \"id\"") != std::string::npos);
}

LB_TEST(recon_scan_sql_pages_with_the_ordering_collation) {
  ScanPlan p;
  p.relation = {"public", "t"};
  p.key_columns = {col("sku", LogicalKind::string, "text")};
  auto sql = build_scan_sql(EndpointKind::postgres, p, {"abc"}, 100);
  LB_CHECK(sql.has_value());
  // Both the boundary and the ordering must carry COLLATE "C". A boundary under
  // the database's default collation while the ORDER BY is byte-ordered skips or
  // repeats rows at every page edge, silently.
  LB_CHECK(sql->find("\"sku\" COLLATE \"C\" > 'abc'") != std::string::npos);
  LB_CHECK(sql->find("ORDER BY \"sku\" COLLATE \"C\"") != std::string::npos);
}

LB_TEST(recon_scan_sql_uses_a_row_constructor_only_for_composite_keys) {
  ScanPlan p;
  p.relation = {"public", "t"};
  p.key_columns = {col("a", LogicalKind::int64), col("b", LogicalKind::int64)};
  auto sql = build_scan_sql(EndpointKind::postgres, p, {"1", "2"}, 10);
  LB_CHECK(sql.has_value());
  LB_CHECK(sql->find("(\"a\", \"b\") > ('1', '2')") != std::string::npos);
}

LB_TEST(recon_scan_sql_omits_the_digest_for_a_keys_only_scan) {
  ScanPlan p = plan_for(EndpointKind::postgres);
  p.need_row_digest = false;
  auto sql = build_scan_sql(EndpointKind::postgres, p, {}, 10);
  LB_CHECK(sql.has_value());
  LB_CHECK(sql->find("md5") == std::string::npos);
}

LB_TEST(recon_scan_sql_quotes_per_engine) {
  auto pg = build_scan_sql(EndpointKind::postgres, plan_for(EndpointKind::postgres), {}, 10);
  auto my = build_scan_sql(EndpointKind::mysql, plan_for(EndpointKind::mysql), {}, 10);
  LB_CHECK(pg.has_value() && my.has_value());
  LB_CHECK(pg->find("\"public\".\"orders\"") != std::string::npos);
  LB_CHECK(my->find("`public`.`orders`") != std::string::npos);
}

LB_TEST(recon_fetch_sql_selects_keys_then_values) {
  auto sql = build_fetch_sql(EndpointKind::postgres, plan_for(EndpointKind::postgres),
                             {{"1"}, {"2"}});
  LB_CHECK(sql.has_value());
  LB_CHECK(sql->find("AS lb_k0") != std::string::npos);
  LB_CHECK(sql->find("AS lb_v0") != std::string::npos);
  LB_CHECK(sql->find("IN (('1'), ('2'))") != std::string::npos);
}

LB_TEST(recon_scan_refuses_a_key_it_cannot_page_from) {
  // Hex is not a literal of the column's own type, so the next page's boundary
  // would compare against the ASCII bytes of the hex digits.
  LB_CHECK(!key_column_usable(col("h", LogicalKind::binary, "bytea")).empty());
  // A float key cannot compare exactly, and a key must.
  LB_CHECK(!key_column_usable(col("f", LogicalKind::float64, "double precision")).empty());
  LB_CHECK(key_column_usable(col("id", LogicalKind::int64, "bigint")).empty());
  LB_CHECK(key_column_usable(col("sku", LogicalKind::string, "text")).empty());
}

// --- the merge join ----------------------------------------------------------

LB_TEST(recon_merge_identical_streams) {
  FakeCursor l({row("1"), row("2"), row("3")});
  FakeCursor r({row("1"), row("2"), row("3")});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(st.has_value());
  LB_CHECK(st->identical());
  LB_CHECK(st->matched_identical == 3);
  LB_CHECK(st->differences() == 0);
}

LB_TEST(recon_merge_finds_each_category) {
  FakeCursor l({row("1", "a"), row("2", "a"), row("4", "a")});
  FakeCursor r({row("2", "b"), row("3", "a"), row("4", "a")});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(st.has_value());
  LB_CHECK(st->only_left == 1);              // 1
  LB_CHECK(st->only_right == 1);             // 3
  LB_CHECK(st->matched_differing == 1);      // 2
  LB_CHECK(st->matched_identical == 1);      // 4
  LB_CHECK(st->differences() == 3);
  LB_CHECK(st->sample_only_left.at(0).at(0) == "1");
  LB_CHECK(st->sample_only_right.at(0).at(0) == "3");
  LB_CHECK(st->sample_differing.at(0).at(0) == "2");
  LB_CHECK(!st->identical());
}

LB_TEST(recon_merge_handles_one_side_empty) {
  FakeCursor l({row("1"), row("2")});
  FakeCursor r({});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(st.has_value());
  LB_CHECK(st->only_left == 2);
  LB_CHECK(st->only_right == 0);
}

LB_TEST(recon_merge_bounds_the_samples) {
  std::vector<DigestRow> many;
  for (int i = 0; i < 50; ++i) many.push_back(row(std::to_string(i)));
  FakeCursor l(many);
  FakeCursor r({});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 5);
  LB_CHECK(st.has_value());
  LB_CHECK(st->only_left == 50);            // counted in full
  LB_CHECK(st->sample_only_left.size() == 5);  // materialised only up to the bound
}

LB_TEST(recon_merge_counts_duplicate_keys) {
  FakeCursor l({row("1"), row("1"), row("2")});
  FakeCursor r({row("1"), row("2")});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(st.has_value());
  LB_CHECK(st->duplicate_left == 1);
  LB_CHECK(st->duplicate_right == 0);
  // A duplicate key is a finding about that side, so the result is not "identical"
  // even though every key matched.
  LB_CHECK(!st->identical());
}

LB_TEST(recon_merge_refuses_an_out_of_order_stream) {
  // The worst failure this design has: if the comparator and the engine's ORDER
  // BY disagree, the join walks past matching rows and reports every one as
  // missing on BOTH sides — no error, and a report that reads like a catastrophe
  // at the destination. It must be an error instead.
  FakeCursor l({row("1"), row("109"), row("11")});  // lexical, not numeric
  FakeCursor r({row("1"), row("11"), row("109")});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::int64)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(!st.has_value());
  LB_CHECK(st.error().message.find("out of order") != std::string::npos);
  // And it names the side, because the fix differs per endpoint.
  LB_CHECK(st.error().message.find("left") != std::string::npos);
}

LB_TEST(recon_merge_accepts_the_same_stream_under_the_right_comparator) {
  // The mirror of the test above: those exact rows ARE ascending for a text key,
  // so the guard must not fire. A check that rejected both would be useless.
  FakeCursor l({row("1"), row("109"), row("11")});
  FakeCursor r({row("1"), row("109"), row("11")});
  const std::vector<ColumnInfo> k = {col("id", LogicalKind::string)};
  auto st = merge_compare(l, r, k, 10);
  LB_CHECK(st.has_value());
  LB_CHECK(st->identical());
}
