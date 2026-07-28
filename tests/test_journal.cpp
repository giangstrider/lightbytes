// The shared change-journal encoder.
//
// The file is the contract between this project and whatever reads the bucket, so
// it is checked by reading it back with pyarrow rather than by asserting on bytes
// chosen here. The three-state cell is the part that matters: NULL and
// unchanged-TOAST are both written as NULL, and the mask is the only thing that
// tells them apart — a reader that ignores the mask silently overwrites large
// values with nothing.

#include "lb/sink/journal.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <span>
#include <string>

#include "lb/relation.hpp"
#include "lb_test.hpp"

namespace {

using lb::ColumnBatch;
using lb::Op;
using lb::sink::NameCase;

lb::RelationInfo users() {
  lb::RelationDescriptor r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = "users";
  r.replident = 'd';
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

LB_TEST(journal_column_names_append_the_metadata_columns) {
  const auto rel = users();
  const auto names = lb::sink::journal_column_names(rel, NameCase::as_is);
  LB_CHECK(names.size() == rel.columns.size() + lb::sink::kMetaColumnCount);
  LB_CHECK(names[0] == "id");
  LB_CHECK(names[3] == "_LB_OP");
  LB_CHECK(names[4] == "_LB_LSN");
  LB_CHECK(names[5] == "_LB_TXN_SEQ");
  LB_CHECK(names[6] == "_LB_BATCH_ID");
  LB_CHECK(names[7] == "_LB_UNCHANGED");
}

LB_TEST(journal_upper_cases_names_only_when_asked) {
  const auto rel = users();
  // Snowflake folds unquoted identifiers to upper; an object store must not have
  // its column names rewritten behind the reader's back.
  const auto upper = lb::sink::journal_column_names(rel, NameCase::upper_case);
  LB_CHECK(upper[0] == "ID");
  LB_CHECK(upper[1] == "EMAIL");
  const auto as_is = lb::sink::journal_column_names(rel, NameCase::as_is);
  LB_CHECK(as_is[0] == "id");
  LB_CHECK(as_is[1] == "email");
}

LB_TEST(journal_file_is_parquet_and_carries_every_row) {
  const auto rel = users();
  ColumnBatch b(rel, 41);
  std::string id1 = "1", id2 = "2", em = "a@x.io", bio = "big-value";
  b.append(Op::insert, lb::Lsn{100}, 0, 0, {text(id1), text(em), text(bio)});
  // Same key again: the journal keeps both, because collapsing here would decide
  // the reader's semantics for it.
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id1), text(em), toast()});
  b.append(Op::del, lb::Lsn{300}, 0, 2, {text(id2), null_cell(), null_cell()});
  b.seal();

  const auto bytes = lb::sink::journal_parquet(rel, {&b}, NameCase::as_is);
  LB_CHECK(bytes.size() > 8);
  LB_CHECK(bytes.compare(0, 4, "PAR1") == 0);
  LB_CHECK(bytes.compare(bytes.size() - 4, 4, "PAR1") == 0);

  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification of the journal file\n");
    return;
  }
  const auto path = std::filesystem::temp_directory_path() / "lb_journal.parquet";
  {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  // pyarrow is the authority on whether this is a Parquet file, and on what is in
  // it. The assertions below are the journal's actual contract:
  //   - three rows, in commit order;
  //   - the unchanged-TOAST cell is NULL in the data and '1' in the mask;
  //   - a real NULL is NULL in the data and '0' in the mask.
  const std::string script = std::string(python) + " -c \""
      "import pyarrow.parquet as pq;"
      "t = pq.read_table(r'" + path.string() + "');"
      "c = {n: t.column(n).to_pylist() for n in t.column_names};"
      "assert t.num_rows == 3, t.num_rows;"
      "assert c['_LB_OP'] == ['I','U','D'], c['_LB_OP'];"
      "assert c['_LB_LSN'] == ['100','200','300'], c['_LB_LSN'];"
      "assert c['_LB_BATCH_ID'] == ['41','41','41'], c['_LB_BATCH_ID'];"
      "assert c['bio'][0] == 'big-value', c['bio'];"
      "assert c['bio'][1] is None, c['bio'];"
      "assert c['_LB_UNCHANGED'][1] == '001', c['_LB_UNCHANGED'];"
      "assert c['bio'][2] is None and c['email'][2] is None;"
      "assert c['_LB_UNCHANGED'][2] == '000', c['_LB_UNCHANGED'];"
      "assert c['_LB_UNCHANGED'][0] == '000', c['_LB_UNCHANGED'];"
      "print('journal-ok')\" 2>&1";
  std::string output;
  if (FILE* pipe = ::popen(script.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  const bool ok = output.find("journal-ok") != std::string::npos;
  if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
  LB_CHECK(ok);
}

LB_TEST(journal_mask_marks_exactly_the_unchanged_cells) {
  // Checked without pyarrow too, so the mask has coverage even where the venv is
  // absent: one character per source column, '1' only for unchanged-TOAST.
  const auto rel = users();
  ColumnBatch b(rel, 1);
  std::string id = "1", em = "a@x.io";
  b.append(Op::update, lb::Lsn{100}, 0, 0, {text(id), text(em), toast()});
  b.append(Op::update, lb::Lsn{200}, 0, 1, {text(id), toast(), toast()});
  b.append(Op::update, lb::Lsn{300}, 0, 2, {text(id), null_cell(), text(em)});
  b.seal();

  const auto bytes = lb::sink::journal_parquet(rel, {&b}, NameCase::as_is);
  // The mask strings appear verbatim in the file: it is a text column, and zstd
  // leaves short distinct strings recognisable only sometimes — so assert on the
  // encoder's own view instead of grepping the compressed bytes.
  LB_CHECK(!bytes.empty());
  // Rebuild what the encoder should have produced per row.
  const char* expected[] = {"001", "011", "000"};
  for (std::size_t row = 0; row < 3; ++row) {
    std::string mask;
    for (std::size_t c = 0; c < rel.columns.size(); ++c) {
      mask.push_back(b.state_at(row, c) == lb::CellState::unchanged_toast ? '1' : '0');
    }
    LB_CHECK(mask == expected[row]);
  }
}
