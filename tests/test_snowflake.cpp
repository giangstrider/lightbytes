#include "lb/sink/snowflake.hpp"

#include "lb/sink/journal.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

#include "lb_test.hpp"

namespace {

lb::RelationInfo users_relation() {
  lb::RelationInfo r;
  r.oid = 16384;
  r.ns = "public";
  r.name = "users";
  r.epoch = 1;
  r.columns.push_back({.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true});
  r.columns.push_back({.name = "email", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  r.columns.push_back({.name = "bio", .source_type_id = 25, .source_type_mod = -1, .is_key = false});
  return r;
}

lb::sink::SnowflakeConfig config() {
  lb::sink::SnowflakeConfig c;
  c.account = "acme";
  c.user = "lightbytes";
  c.database = "ANALYTICS";
  c.schema = "RAW";
  c.stage_url = "s3://acme-stage/lb/";
  return c;
}

bool contains(const std::string& haystack, const std::string& needle) {
  return haystack.find(needle) != std::string::npos;
}

}  // namespace

LB_TEST(snowflake_file_names_are_deterministic) {
  const auto rel = users_relation();
  const auto a = lb::sink::stage_file_name(rel, lb::Lsn{0x1000}, lb::Lsn{0x2000}, 7);
  const auto b = lb::sink::stage_file_name(rel, lb::Lsn{0x1000}, lb::Lsn{0x2000}, 7);
  // Replaying the same batch after a crash must regenerate the same name —
  // that is what lets Snowflake's load history reject the duplicate.
  LB_CHECK(a == b);
  LB_CHECK(a == "PUBLIC_USERS_0000000000001000_0000000000002000_0000000000000007.parquet");

  // Different batches must not collide.
  LB_CHECK(a != lb::sink::stage_file_name(rel, lb::Lsn{0x1000}, lb::Lsn{0x2000}, 8));
  LB_CHECK(a != lb::sink::stage_file_name(rel, lb::Lsn{0x1001}, lb::Lsn{0x2000}, 7));
}

LB_TEST(snowflake_journal_ddl_carries_metadata_columns) {
  const auto sql = lb::sink::journal_ddl(users_relation(), config());
  LB_CHECK(contains(sql, "\"ANALYTICS\".\"RAW\".\"USERS__LB_JOURNAL\""));
  LB_CHECK(contains(sql, "\"ID\" STRING"));
  LB_CHECK(contains(sql, "\"EMAIL\" STRING"));
  LB_CHECK(contains(sql, "_LB_LSN"));
  LB_CHECK(contains(sql, "_LB_TXN_SEQ"));
  LB_CHECK(contains(sql, "_LB_UNCHANGED"));
  LB_CHECK(contains(sql, "IF NOT EXISTS"));
}

LB_TEST(snowflake_copy_into_aborts_rather_than_skipping_rows) {
  const auto sql = lb::sink::copy_into_sql(users_relation(), config(), "F.parquet");
  LB_CHECK(contains(sql, "COPY INTO \"ANALYTICS\".\"RAW\".\"USERS__LB_JOURNAL\""));
  LB_CHECK(contains(sql, "'s3://acme-stage/lb/F.parquet'"));
  LB_CHECK(contains(sql, "TYPE = PARQUET"));
  LB_CHECK(contains(sql, "MATCH_BY_COLUMN_NAME"));
  // Silently skipping bad rows is data loss dressed as success.
  LB_CHECK(contains(sql, "ON_ERROR = ABORT_STATEMENT"));
  LB_CHECK(!contains(sql, "CONTINUE"));
}

LB_TEST(snowflake_merge_dedupes_order_insensitively_and_guards_toast) {
  const auto sql = lb::sink::merge_sql(users_relation(), config());
  // One row per key, highest (lsn, seq) wins — so replayed or out-of-order
  // files converge instead of fighting.
  LB_CHECK(contains(sql, "QUALIFY ROW_NUMBER() OVER (PARTITION BY s.\"ID\""));
  LB_CHECK(contains(sql, "ORDER BY _LB_LSN DESC, _LB_TXN_SEQ DESC) = 1"));
  LB_CHECK(contains(sql, "WHEN MATCHED AND s._LB_OP = 'D' THEN DELETE"));
  // Unchanged TOAST columns keep the destination value.
  LB_CHECK(contains(sql, "SUBSTR(s._LB_UNCHANGED, 3, 1) = '1' THEN t.\"BIO\""));
  // Identity columns are never rewritten.
  LB_CHECK(!contains(sql, "t.\"ID\" = CASE"));
  LB_CHECK(contains(sql, "WHEN NOT MATCHED AND s._LB_OP <> 'D' THEN INSERT"));
}

LB_TEST(snowflake_parquet_encoding_includes_metadata_and_mask) {
  const auto rel = users_relation();
  lb::ColumnBatch batch(rel, /*batch_id=*/42);
  const std::string id = "1", email = "a@x.io", bio = "long";
  const auto text = [](const std::string& s) {
    return lb::Cell{
        .kind = lb::CellKind::text,
        .data = std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(s.data()), s.size())};
  };
  batch.append(lb::Op::insert, lb::Lsn{0x500}, 1, 0, {text(id), text(email), text(bio)});
  batch.append(lb::Op::update, lb::Lsn{0x501}, 1, 1,
               {text(id), text(email),
                {.kind = lb::CellKind::unchanged_toast, .data = {}}});

  const auto bytes = lb::sink::journal_parquet(rel, {&batch}, lb::sink::NameCase::upper_case);
  LB_CHECK(bytes.size() > 12);
  LB_CHECK(bytes.compare(0, 4, "PAR1") == 0);
  LB_CHECK(bytes.compare(bytes.size() - 4, 4, "PAR1") == 0);

  // Read it back with pyarrow: the file Snowflake would ingest must actually
  // parse, carry the metadata columns, and encode the unchanged-TOAST mask.
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification of CDC parquet\n");
    return;
  }
  const auto path = (std::filesystem::temp_directory_path() / "lb_cdc.parquet").string();
  {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  const std::string script =
      std::string(python) + " -c \"" +
      "import pyarrow.parquet as pq;"
      "t = pq.read_table('" + path + "'); c = t.to_pydict();"
      "assert t.num_rows == 2, t.num_rows;"
      "assert c['ID'] == ['1','1'], c['ID'];"
      "assert c['_LB_OP'] == ['I','U'], c['_LB_OP'];"
      "assert c['_LB_LSN'] == ['1280','1281'], c['_LB_LSN'];"
      "assert c['_LB_TXN_SEQ'] == ['0','1'], c['_LB_TXN_SEQ'];"
      "assert c['_LB_UNCHANGED'] == ['000','001'], c['_LB_UNCHANGED'];"
      "assert c['BIO'] == ['long', None], c['BIO'];"
      "print('cdc-parquet-ok')\" 2>&1";
  std::string output;
  if (FILE* pipe = ::popen(script.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  const bool ok = output.find("cdc-parquet-ok") != std::string::npos;
  if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
  LB_CHECK(ok);
}
