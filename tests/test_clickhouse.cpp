// ClickHouse sink: DDL, RowBinary, and the per-PK collapse.
//
// The collapse is where the danger is. ReplacingMergeTree replaces whole rows, so
// an unchanged-TOAST placeholder that reaches the table becomes the winning
// version and the merge discards the row holding the real value — silently, at
// whatever later moment a background merge runs. These tests pin that no
// placeholder ever survives the collapse unnoticed: either it is resolved from an
// earlier row for the same key, or it is reported as needing a lookup against the
// target.

#include "lb/sink/clickhouse.hpp"

#include <span>
#include <string>
#include <vector>

#include "lb/relation.hpp"
#include "lb_test.hpp"

namespace {

using lb::ColumnBatch;
using lb::Op;
using lb::sink::CollapsedRow;

lb::RelationInfo users() {
  lb::RelationDescriptor r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = "users";
  r.columns.push_back({.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true});
  r.columns.push_back({.name = "email", .source_type_id = 25, .source_type_mod = -1});
  r.columns.push_back({.name = "bio", .source_type_id = 25, .source_type_mod = -1});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16384);
}

lb::Cell text(const std::string& s) {
  return {.kind = lb::CellKind::text,
          .data = std::span<const std::byte>(reinterpret_cast<const std::byte*>(s.data()),
                                             s.size())};
}
lb::Cell null_cell() { return {.kind = lb::CellKind::null, .data = {}}; }
lb::Cell toast() { return {.kind = lb::CellKind::unchanged_toast, .data = {}}; }

}  // namespace

LB_TEST(clickhouse_ddl_uses_replacing_mergetree_with_a_delete_flag) {
  const auto sql = lb::sink::target_ddl("cdc", users());
  LB_CHECK(sql.find("ReplacingMergeTree(`_lb_version`, `_lb_is_deleted`)") != std::string::npos);
  LB_CHECK(sql.find("ORDER BY (`id`)") != std::string::npos);
  // The sorting key cannot be Nullable; the rest must be, because the source can
  // legitimately send NULL.
  LB_CHECK(sql.find("`id` String") != std::string::npos);
  LB_CHECK(sql.find("`email` Nullable(String)") != std::string::npos);
  LB_CHECK(sql.find("`bio` Nullable(String)") != std::string::npos);
  // Schema and table are folded together: ClickHouse has one level of database.
  LB_CHECK(sql.find("`cdc`.`public_users`") != std::string::npos);
}

LB_TEST(clickhouse_progress_table_is_read_with_max) {
  const auto sql = lb::sink::progress_ddl("cdc");
  // Versioned by the position itself, so `max()` is correct even before a merge
  // has collapsed older rows.
  LB_CHECK(sql.find("ReplacingMergeTree(`last_applied_commit_lsn`)") != std::string::npos);
  LB_CHECK(sql.find("ORDER BY `pipeline_id`") != std::string::npos);
}

LB_TEST(clickhouse_insert_carries_a_deduplication_token) {
  const auto sql = lb::sink::insert_sql("cdc", users(), "public.users:100:200:7");
  LB_CHECK(sql.find("FORMAT RowBinary") != std::string::npos);
  LB_CHECK(sql.find("insert_deduplication_token = 'public.users:100:200:7'") != std::string::npos);
  LB_CHECK(sql.find("`_lb_version`, `_lb_is_deleted`") != std::string::npos);
  // Without a token the setting is omitted rather than sent empty.
  LB_CHECK(lb::sink::insert_sql("cdc", users(), "").find("insert_deduplication_token") ==
           std::string::npos);
}

LB_TEST(clickhouse_collapse_keeps_the_greatest_version_per_key) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e1 = "a@x.io", e2 = "b@x.io", bio = "big";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(e1), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(e2), text(bio)});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  LB_CHECK(rows[0].version == 200);
  LB_CHECK(rows[0].cells[1].value_or("") == "b@x.io");
  LB_CHECK(!rows[0].deleted);
  // The collapse is what makes a plain UInt64 version safe: one row per
  // (key, commit position), so the position alone totally orders a key.
  LB_CHECK(rows[0].unresolved.empty());
}

LB_TEST(clickhouse_collapse_resolves_a_placeholder_from_an_earlier_row) {
  // The case that would destroy data: the update carrying the placeholder wins, so
  // without back-filling, the real value inserted a moment earlier is lost the next
  // time a merge runs.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e = "a@x.io", bio = "the-big-value";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(e), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(e), toast()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  LB_CHECK(rows[0].version == 200);
  LB_CHECK(rows[0].cells[2].value_or("") == "the-big-value");
  LB_CHECK(rows[0].unresolved.empty());
}

LB_TEST(clickhouse_collapse_carries_a_value_through_a_chain_of_placeholders) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e = "a@x.io", bio = "original";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(e), text(bio)});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), text(e), toast()});
  b.append(Op::update, lb::Lsn{300}, 0, 2, {text(id), text(e), toast()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  LB_CHECK(rows[0].version == 300);
  LB_CHECK(rows[0].cells[2].value_or("") == "original");
}

LB_TEST(clickhouse_collapse_reports_a_placeholder_it_cannot_resolve) {
  // A lone update: the value lives only in the destination, so the sink must go and
  // fetch it rather than insert anything. Reporting it as resolved-to-NULL here is
  // exactly the corruption this guards.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e = "a@x.io";
  b.append(Op::update, lb::Lsn{100}, 0, 0, {text(id), text(e), toast()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  LB_CHECK(rows[0].unresolved.size() == 1);
  if (!rows[0].unresolved.empty()) LB_CHECK(rows[0].unresolved[0] == 2);
  // Emphatically not NULL.
  LB_CHECK(!rows[0].cells[2].has_value());
}

LB_TEST(clickhouse_collapse_keeps_a_real_null_distinct_from_a_placeholder) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e = "a@x.io";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(e), null_cell()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  // NULL is a value the source stated, so it is resolved, not outstanding.
  LB_CHECK(rows[0].unresolved.empty());
  LB_CHECK(!rows[0].cells[2].has_value());
}

LB_TEST(clickhouse_collapse_marks_a_delete) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", e = "a@x.io", bio = "big";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id), text(e), text(bio)});
  b.append(Op::del, lb::Lsn{200}, 0, 1, {text(id), null_cell(), null_cell()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 1);
  if (rows.empty()) return;
  LB_CHECK(rows[0].deleted);
  LB_CHECK(rows[0].version == 200);
}

LB_TEST(clickhouse_collapse_keeps_keys_separate) {
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id1 = "1", id2 = "2", e = "a@x.io", b1 = "one", b2 = "two";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id1), text(e), text(b1)});
  b.append(Op::insert, lb::Lsn{110}, 0, 1, {text(id2), text(e), text(b2)});
  b.append(Op::update, lb::Lsn{200}, 0, 2, {text(id1), text(e), toast()});
  b.append(Op::update, lb::Lsn{210}, 0, 3, {text(id2), text(e), toast()});
  b.seal();

  const auto rows = lb::sink::collapse_per_pk(rel, {&b});
  LB_CHECK(rows.size() == 2);
  if (rows.size() < 2) return;
  LB_CHECK(rows[0].cells[2].value_or("") == "one");
  LB_CHECK(rows[1].cells[2].value_or("") == "two");
}

LB_TEST(clickhouse_rowbinary_encodes_nullability_and_the_trailing_metadata) {
  const auto rel = users();
  std::vector<CollapsedRow> rows(1);
  rows[0].cells = {std::string("1"), std::nullopt, std::string("hi")};
  rows[0].version = 0x0102030405060708ULL;
  rows[0].deleted = false;

  const auto body = lb::sink::rowbinary_encode(rel, rows);
  // id: not nullable -> varint length 1, then '1'
  LB_CHECK(body[0] == '\x01');
  LB_CHECK(body[1] == '1');
  // email: nullable and NULL -> a single 1 byte, no value
  LB_CHECK(body[2] == '\x01');
  // bio: nullable and present -> 0 byte, then length 2, then "hi"
  LB_CHECK(body[3] == '\0');
  LB_CHECK(body[4] == '\x02');
  LB_CHECK(body[5] == 'h' && body[6] == 'i');
  // version: little-endian UInt64
  LB_CHECK(static_cast<unsigned char>(body[7]) == 0x08);
  LB_CHECK(static_cast<unsigned char>(body[14]) == 0x01);
  LB_CHECK(body[15] == '\0');  // not deleted
  LB_CHECK(body.size() == 16);
}

LB_TEST(clickhouse_rowbinary_length_prefix_handles_values_over_127_bytes) {
  // Varint, not a single byte: a 200-character value is the common case here, and
  // getting the continuation bit wrong would corrupt every large value.
  const auto rel = users();
  std::vector<CollapsedRow> rows(1);
  const std::string big(200, 'x');
  rows[0].cells = {std::string("1"), std::nullopt, big};
  const auto body = lb::sink::rowbinary_encode(rel, rows);
  // 200 = 0xC8 -> varint 0xC8 0x01
  const auto at = body.find(std::string("\xC8\x01", 2));
  LB_CHECK(at != std::string::npos);
  LB_CHECK(body.find(big) != std::string::npos);
}

LB_TEST(clickhouse_mask_lookup_reads_through_final) {
  const auto rel = users();
  std::vector<CollapsedRow> rows(2);
  rows[0].cells = {std::string("1"), std::string("a"), std::nullopt};
  rows[0].unresolved = {2};
  rows[1].cells = {std::string("2"), std::string("b"), std::string("known")};

  const auto sql = lb::sink::mask_lookup_sql("cdc", rel, rows, {2});
  // FINAL, or an unmerged older part could answer for a key whose newer version is
  // already inserted.
  LB_CHECK(sql.find(" FINAL WHERE ") != std::string::npos);
  LB_CHECK(sql.find("`id` IN ('1')") != std::string::npos);
  // Only the row that needs it appears.
  LB_CHECK(sql.find("'2'") == std::string::npos);
  LB_CHECK(sql.find("FORMAT TabSeparated") != std::string::npos);
}

LB_TEST(clickhouse_quotes_literals_safely) {
  LB_CHECK(lb::sink::ch_quote("plain") == "'plain'");
  LB_CHECK(lb::sink::ch_quote("it's") == "'it\\'s'");
  LB_CHECK(lb::sink::ch_quote("back\\slash") == "'back\\\\slash'");
}

LB_TEST(clickhouse_refuses_a_relation_with_no_replica_identity) {
  lb::RelationDescriptor r;
  r.rel_id = 99;
  r.ns = "public";
  r.name = "keyless";
  r.columns.push_back({.name = "v", .source_type_id = 25, .source_type_mod = -1});
  lb::RelationCache cache;
  (void)cache.apply(r);
  const auto& rel = *cache.find(99);

  auto sink = lb::sink::ClickHouseSink::open({}, "pipe");
  LB_CHECK(sink.has_value());
  if (sink) {
    // No key means no sorting key, and deduplication depends on it — so this fails
    // rather than silently creating a table that never collapses anything.
    const auto r2 = sink->ensure_target_table(rel);
    LB_CHECK(!r2.has_value());
    if (!r2) LB_CHECK(r2.error().cls == lb::ErrorClass::sink_apply);
  }
}
