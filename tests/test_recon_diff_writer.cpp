// The diff file: escaping, the NULL/empty distinction, and format validity.
//
// This file is the actionable output — the summary on stdout answers "is it
// broken?" and this answers "fix it" — so a value that survives the comparison
// and then gets mangled on the way out is the same bug one step later.

#include "lb/recon/diff_writer.hpp"

#include <cstdio>
#include <fstream>
#include <sstream>

#include "lb_test.hpp"

namespace {

using lb::recon::DiffFormat;
using lb::recon::DiffWriter;

std::string tmp_path(const char* name) {
  const char* dir = std::getenv("TMPDIR");
  return std::string(dir != nullptr ? dir : "/tmp") + "/lb-diff-test-" + name;
}

std::string read_all(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

}  // namespace

LB_TEST(diff_writer_csv_header_names_the_key_columns) {
  const auto path = tmp_path("hdr.csv");
  {
    auto w = DiffWriter::create(path, DiffFormat::csv, {"tenant", "id"});
    LB_CHECK(w.has_value());
    LB_CHECK((*w)->membership("only_left", {"acme", "7"}).has_value());
    LB_CHECK((*w)->finish().has_value());
  }
  const auto body = read_all(path);
  // Key columns first and named, so a composite key stays structured instead of
  // being flattened into one field that needs its own escaping rule.
  LB_CHECK(body.starts_with("tenant,id,change,column,left,right\n"));
  LB_CHECK(body.find("acme,7,only_left,,,\n") != std::string::npos);
  std::remove(path.c_str());
}

LB_TEST(diff_writer_csv_escapes_the_awkward_bytes) {
  const auto path = tmp_path("esc.csv");
  {
    auto w = DiffWriter::create(path, DiffFormat::csv, {"id"});
    LB_CHECK(w.has_value());
    LB_CHECK((*w)->value_difference({"1"}, "note", std::string("a,b"),
                                    std::string("say \"hi\"")).has_value());
    LB_CHECK((*w)->value_difference({"2"}, "note", std::string("two\nlines"),
                                    std::string("x")).has_value());
    LB_CHECK((*w)->finish().has_value());
  }
  const auto body = read_all(path);
  LB_CHECK(body.find("\"a,b\"") != std::string::npos);
  LB_CHECK(body.find("\"say \"\"hi\"\"\"") != std::string::npos);
  LB_CHECK(body.find("\"two\nlines\"") != std::string::npos);
  std::remove(path.c_str());
}

LB_TEST(diff_writer_keeps_null_and_the_empty_string_apart) {
  // The distinction the whole canonical form exists to preserve. Losing it in
  // the output file would mean a comparison that got it right and a report that
  // did not.
  const auto path = tmp_path("null.csv");
  {
    auto w = DiffWriter::create(path, DiffFormat::csv, {"id"});
    LB_CHECK(w.has_value());
    LB_CHECK((*w)->value_difference({"1"}, "note", std::nullopt, std::string("")).has_value());
    LB_CHECK((*w)->finish().has_value());
  }
  // NULL is an unquoted empty field, the empty string a quoted one — the same
  // convention Postgres' CSV export uses and the CSV reader here understands.
  LB_CHECK(read_all(path).find("1,differs,note,,\"\"\n") != std::string::npos);
  std::remove(path.c_str());
}

LB_TEST(diff_writer_ndjson_is_one_object_per_line) {
  const auto path = tmp_path("d.ndjson");
  {
    auto w = DiffWriter::create(path, DiffFormat::ndjson, {"id"});
    LB_CHECK(w.has_value());
    LB_CHECK((*w)->membership("only_right", {"9"}).has_value());
    LB_CHECK((*w)->value_difference({"1"}, "amount", std::string("1.5"),
                                    std::nullopt).has_value());
    LB_CHECK((*w)->finish().has_value());
  }
  const auto body = read_all(path);
  LB_CHECK(body.find("{\"change\":\"only_right\",\"key\":{\"id\":\"9\"}}\n") != std::string::npos);
  // A missing value is JSON null, not the string "null".
  LB_CHECK(body.find("\"right\":null") != std::string::npos);
  LB_CHECK(body.find("\"left\":\"1.5\"") != std::string::npos);
  std::remove(path.c_str());
}

LB_TEST(diff_writer_counts_every_row_it_wrote) {
  const auto path = tmp_path("count.csv");
  auto w = DiffWriter::create(path, DiffFormat::csv, {"id"});
  LB_CHECK(w.has_value());
  for (int i = 0; i < 250; ++i) {
    LB_CHECK((*w)->membership("only_left", {std::to_string(i)}).has_value());
  }
  LB_CHECK((*w)->rows_written() == 250);
  LB_CHECK((*w)->finish().has_value());
  std::remove(path.c_str());
}

LB_TEST(diff_writer_rejects_an_unwritable_path_rather_than_dropping_the_diff) {
  auto w = DiffWriter::create("/nonexistent-dir-lb/x.csv", DiffFormat::csv, {"id"});
  LB_CHECK(!w.has_value());
}

LB_TEST(diff_format_parsing) {
  LB_CHECK(lb::recon::diff_format_from_string("").has_value());
  LB_CHECK(lb::recon::diff_format_from_string("csv").has_value());
  LB_CHECK(lb::recon::diff_format_from_string("ndjson").has_value());
  LB_CHECK(!lb::recon::diff_format_from_string("parquet").has_value());
}
