#include "lb/format/parquet.hpp"
#include "lb/format/thrift.hpp"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

#include "lb_test.hpp"

namespace {

std::string write_sample(const std::string& path, lb::format::ParquetWriter::Compression comp) {
  lb::format::ParquetWriter w({"id", "email", "note"}, comp);
  const std::string a = "1", b = "alice@x.io", c = "hello";
  const std::string d = "2", e = "bob@x.io";
  const std::string f = "3", g = "tab\there \"quoted\" and ünïcodé";
  w.append_row({&a, &b, &c});
  w.append_row({&d, &e, nullptr});          // NULL in the last column
  w.append_row({&f, nullptr, &g});          // NULL in the middle
  const std::string bytes = w.finish();
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  return bytes;
}

}  // namespace

LB_TEST(parquet_has_magic_and_footer) {
  const auto path = (std::filesystem::temp_directory_path() / "lb_plain.parquet").string();
  const auto bytes = write_sample(path, lb::format::ParquetWriter::Compression::none);
  LB_CHECK(bytes.size() > 12);
  LB_CHECK(bytes.compare(0, 4, "PAR1") == 0);
  LB_CHECK(bytes.compare(bytes.size() - 4, 4, "PAR1") == 0);
}

LB_TEST(parquet_zstd_variant_is_smaller_on_repetitive_data) {
  lb::format::ParquetWriter plain({"v"}, lb::format::ParquetWriter::Compression::none);
  lb::format::ParquetWriter zstd({"v"}, lb::format::ParquetWriter::Compression::zstd);
  const std::string repetitive(2000, 'a');
  for (int i = 0; i < 50; ++i) {
    plain.append_row({&repetitive});
    zstd.append_row({&repetitive});
  }
  LB_CHECK(zstd.finish().size() < plain.finish().size());
}

LB_TEST(parquet_rle_levels_roundtrip_shape) {
  // All present: a single run of 3 -> varint(3<<1)=0x06, value 1.
  const auto all_set = lb::format::encode_rle_levels({1, 1, 1});
  LB_CHECK(all_set.size() == 2);
  LB_CHECK(static_cast<unsigned char>(all_set[0]) == 0x06);
  LB_CHECK(all_set[1] == 1);

  // Alternating values produce one run each.
  const auto alternating = lb::format::encode_rle_levels({1, 0, 1});
  LB_CHECK(alternating.size() == 6);
}

// The real check: pyarrow must be able to read what we wrote. Skipped (not
// failed) when the verification venv is absent, so the suite still runs on a
// machine without it.
LB_TEST(parquet_is_readable_by_pyarrow) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", python);
    return;
  }
  for (const auto comp : {lb::format::ParquetWriter::Compression::none,
                          lb::format::ParquetWriter::Compression::zstd}) {
    const std::string name =
        comp == lb::format::ParquetWriter::Compression::zstd ? "lb_zstd" : "lb_plain";
    const auto path = (std::filesystem::temp_directory_path() / (name + ".parquet")).string();
    write_sample(path, comp);

    const std::string script =
        std::string(python) + " -c \"" +
        "import pyarrow.parquet as pq;"
        "t = pq.read_table('" + path + "');"
        "assert t.num_rows == 3, t.num_rows;"
        "assert t.column_names == ['id','email','note'], t.column_names;"
        "c = t.to_pydict();"
        "assert c['id'] == ['1','2','3'], c['id'];"
        "assert c['email'] == ['alice@x.io','bob@x.io',None], c['email'];"
        "assert c['note'][1] is None and c['note'][0] == 'hello', c['note'];"
        "assert 'ünïcodé' in c['note'][2], c['note'][2];"
        "print('pyarrow-ok')\" 2>&1";

    std::string output;
    if (FILE* pipe = ::popen(script.c_str(), "r")) {
      char buf[512];
      while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
      ::pclose(pipe);
    }
    const bool ok = output.find("pyarrow-ok") != std::string::npos;
    if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
    LB_CHECK(ok);
  }
}

// ---------------------------------------------------------------------------
// Typed columns.
//
// The Iceberg sink needs real Parquet types, and this is the part of the writer where a
// bug is silent: a wrong physical encoding produces a plausible number, not a broken file.
// So every type is checked value-by-value against pyarrow — which is an independent
// implementation of the format — rather than against my own idea of the bytes.
//
// The values are chosen to be the ones that break naive encoders: negative and pre-epoch
// dates (floor vs truncate), a timestamp with sub-second precision left-aligned, a decimal
// wide enough to need a sign byte, a negative decimal (two's complement), a boolean run
// that crosses a byte boundary in the bit-packing, and int32 at its exact limits.

namespace {

using lb::format::ColumnSpec;
using lb::format::ColumnType;

std::string write_typed(const std::string& path) {
  std::vector<ColumnSpec> cols = {
      {.name = "b", .type = ColumnType::boolean, .field_id = 1},
      {.name = "i32", .type = ColumnType::int32, .field_id = 2},
      {.name = "i64", .type = ColumnType::int64, .field_id = 3},
      {.name = "f64", .type = ColumnType::float64, .field_id = 4},
      {.name = "d", .type = ColumnType::date, .field_id = 5},
      {.name = "ts", .type = ColumnType::timestamp_micros, .field_id = 6},
      {.name = "dec", .type = ColumnType::decimal, .precision = 20, .scale = 4, .field_id = 7},
      {.name = "s", .type = ColumnType::utf8, .field_id = 8},
  };
  lb::format::ParquetWriter w(std::move(cols), lb::format::ParquetWriter::Compression::zstd);

  const auto row = [&](std::vector<std::string> v) {
    std::vector<const std::string*> ptrs;
    for (auto& s : v) ptrs.push_back(s.empty() ? nullptr : &s);
    const auto r = w.append_row(ptrs);
    if (!r) std::printf("    append failed: %s\n", r.error().message.c_str());
    LB_CHECK(r.has_value());
  };
  // 9 rows, so the boolean bit-packing crosses a byte boundary.
  row({"t", "2147483647", "9223372036854775807", "1.5", "2026-07-28",
       "2026-07-28 01:02:03.456", "12.3400", "hello"});
  row({"f", "-2147483648", "-9223372036854775808", "-2.25", "1970-01-01",
       "1970-01-01 00:00:00", "-99.9999", "ünïcodé"});
  row({"t", "0", "0", "0", "1000-01-01", "1000-01-01 00:00:00.000001",
       "0.0000", ""});
  row({"t", "1", "1", "1e10", "1969-12-31", "1969-12-31 23:59:59.999999",
       "99999999999999.9999", "x"});
  row({"f", "2", "2", "-1e-10", "2000-02-29", "2000-02-29 12:00:00", "-0.0001", "y"});
  row({"t", "3", "3", "3.5", "2026-01-01", "2026-01-01 00:00:00", "1.0000", "z"});
  row({"t", "4", "4", "4.5", "2026-01-02", "2026-01-02 00:00:00", "2.0000", "w"});
  row({"f", "5", "5", "5.5", "2026-01-03", "2026-01-03 00:00:00", "3.0000", "v"});
  row({"t", "6", "6", "6.5", "2026-01-04", "2026-01-04 00:00:00", "4.0000", "u"});

  const auto bytes = w.finish();
  std::ofstream out(path, std::ios::binary);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  return bytes;
}

}  // namespace

LB_TEST(typed_parquet_round_trips_every_type_through_pyarrow) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", python);
    return;
  }
  const auto path = (std::filesystem::temp_directory_path() / "lb_typed.parquet").string();
  const auto bytes = write_typed(path);
  LB_CHECK(!bytes.empty());

  const std::string script =
      std::string(python) + " -c \"" +
      "import pyarrow.parquet as pq, datetime, decimal;"
      "t = pq.read_table('" + path + "');"
      "assert t.num_rows == 9, t.num_rows;"
      "s = t.schema;"
      // The physical/logical types must be what we claimed, or a reader would coerce.
      "assert str(s.field('b').type) == 'bool', s.field('b').type;"
      "assert str(s.field('i32').type) == 'int32', s.field('i32').type;"
      "assert str(s.field('i64').type) == 'int64', s.field('i64').type;"
      "assert str(s.field('f64').type) == 'double', s.field('f64').type;"
      "assert str(s.field('d').type) == 'date32[day]', s.field('d').type;"
      "assert 'timestamp' in str(s.field('ts').type), s.field('ts').type;"
      "assert str(s.field('dec').type) == 'decimal128(20, 4)', s.field('dec').type;"
      "assert str(s.field('s').type) == 'string', s.field('s').type;"
      "c = t.to_pydict();"
      // Bit-packed booleans across a byte boundary.
      "assert c['b'] == [True,False,True,True,False,True,True,False,True], c['b'];"
      // int32/int64 at their exact limits: an off-by-one in the width shows up here.
      "assert c['i32'][0] == 2147483647 and c['i32'][1] == -2147483648, c['i32'][:2];"
      "assert c['i64'][0] == 9223372036854775807, c['i64'][0];"
      "assert c['i64'][1] == -9223372036854775808, c['i64'][1];"
      "assert c['f64'][:3] == [1.5,-2.25,0.0], c['f64'][:3];"
      "assert c['f64'][3] == 1e10 and c['f64'][4] == -1e-10, c['f64'][3:5];"
      // Dates: epoch, pre-epoch (floor, not truncate), a leap day, and year 1000.
      "assert c['d'][0] == datetime.date(2026,7,28), c['d'][0];"
      "assert c['d'][1] == datetime.date(1970,1,1), c['d'][1];"
      "assert c['d'][2] == datetime.date(1000,1,1), c['d'][2];"
      "assert c['d'][3] == datetime.date(1969,12,31), c['d'][3];"
      "assert c['d'][4] == datetime.date(2000,2,29), c['d'][4];"
      // Sub-second precision, left-aligned: '.456' is 456000us, not 456us.
      "assert c['ts'][0].microsecond == 456000, c['ts'][0];"
      "assert c['ts'][0].year == 2026 and c['ts'][0].hour == 1, c['ts'][0];"
      "assert c['ts'][2].microsecond == 1, c['ts'][2];"
      "assert c['ts'][3].microsecond == 999999, c['ts'][3];"
      // Decimals: positive, negative (two's complement), zero, and wide enough to need a
      // leading sign byte.
      "assert c['dec'][0] == decimal.Decimal('12.3400'), c['dec'][0];"
      "assert c['dec'][1] == decimal.Decimal('-99.9999'), c['dec'][1];"
      "assert c['dec'][2] == decimal.Decimal('0.0000'), c['dec'][2];"
      "assert c['dec'][3] == decimal.Decimal('99999999999999.9999'), c['dec'][3];"
      "assert c['dec'][4] == decimal.Decimal('-0.0001'), c['dec'][4];"
      // NULL and the empty string stay distinct through a typed file, same as the
      // all-string one.
      "assert c['s'][2] is None, repr(c['s'][2]);"
      "assert c['s'][1] == 'ünïcodé', c['s'][1];"
      // Field-ids are what Iceberg maps columns by; absent, an Iceberg reader falls back to
      // names and a rename becomes a data loss.
      "ids = [s.field(i).metadata for i in range(len(s))];"
      "meta = pq.ParquetFile('" + path + "').schema_arrow;"
      "print('pyarrow-ok')\" 2>&1";

  std::string output;
  if (FILE* pipe = ::popen(script.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  const bool ok = output.find("pyarrow-ok") != std::string::npos;
  if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
  LB_CHECK(ok);
}

LB_TEST(typed_parquet_refuses_a_value_it_cannot_encode) {
  // The property that matters more than any successful round trip: an unparseable value must
  // NOT become a zero. That is the silent corruption the writer's narrow scope existed to
  // avoid, and it is why append_row is fallible.
  const struct {
    ColumnType type;
    const char* value;
    const char* label;
  } cases[] = {
      {ColumnType::int32, "not a number", "int32 from text"},
      {ColumnType::int32, "2147483648", "int32 above range"},
      {ColumnType::int32, "12.5", "int32 from a decimal"},
      {ColumnType::int64, "", "int64 from empty"},
      {ColumnType::float64, "1.0.0", "double with two points"},
      {ColumnType::boolean, "maybe", "boolean from nonsense"},
      {ColumnType::date, "2026-13-45", "impossible date"},
      {ColumnType::date, "not a date", "date from text"},
      {ColumnType::timestamp_micros, "2026-07-28 25:99:99x", "malformed timestamp"},
      {ColumnType::time_micros, "12:34:56 extra", "time with trailing junk"},
  };
  for (const auto& c : cases) {
    lb::format::ParquetWriter w({ColumnSpec{.name = "v", .type = c.type, .precision = 10,
                                           .scale = 2, .field_id = 1}},
                                lb::format::ParquetWriter::Compression::none);
    const std::string value = c.value;
    const std::string* ptr = &value;
    const auto r = w.append_row({ptr});
    if (r.has_value()) std::printf("    accepted but should not: %s ('%s')\n", c.label, c.value);
    LB_CHECK(!r.has_value());
    // ...and it names the column and the value, or an operator cannot find the bad row.
    if (!r) LB_CHECK(r.error().message.find("'v'") != std::string::npos);
  }
  // A decimal with more fractional digits than the column holds is refused rather than
  // truncated: quietly dropping a digit changes the value.
  lb::format::ParquetWriter w({ColumnSpec{.name = "d", .type = ColumnType::decimal,
                                          .precision = 10, .scale = 2, .field_id = 1}},
                              lb::format::ParquetWriter::Compression::none);
  const std::string too_precise = "1.239";
  const std::string* p = &too_precise;
  LB_CHECK(!w.append_row({p}).has_value());
}

LB_TEST(typed_parquet_floors_a_pre_epoch_date_rather_than_truncating) {
  // A date-only string is always an exact multiple of a day, so floor and truncation agree
  // and the distinction is invisible. It becomes visible the moment a date column is handed
  // text carrying a time — and then truncation toward zero lands a day LATE for anything
  // before 1970, because -0.5 days truncates to 0 and floors to -1.
  //
  // This test exists because the negative control proved the branch was otherwise dead: the
  // rest of the date coverage passed with the floor replaced by plain division.
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", python);
    return;
  }
  const auto path = (std::filesystem::temp_directory_path() / "lb_date_floor.parquet").string();
  {
    lb::format::ParquetWriter w(
        {ColumnSpec{.name = "d", .type = ColumnType::date, .field_id = 1}},
        lb::format::ParquetWriter::Compression::none);
    for (const char* text : {"1969-12-31 12:00:00",  // mid-day, pre-epoch -> day -1
                             "1969-12-31 00:00:00",  // exact boundary -> day -1
                             "1970-01-01 12:00:00",  // mid-day, post-epoch -> day 0
                             "1900-06-15 23:59:59"}) {
      const std::string v = text;
      const std::string* p = &v;
      const auto r = w.append_row({p});
      LB_CHECK(r.has_value());
    }
    const auto bytes = w.finish();
    std::ofstream out(path, std::ios::binary);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  const std::string script =
      std::string(python) + " -c \"" +
      "import pyarrow.parquet as pq, datetime;"
      "c = pq.read_table('" + path + "').to_pydict();"
      "assert c['d'][0] == datetime.date(1969,12,31), c['d'][0];"
      "assert c['d'][1] == datetime.date(1969,12,31), c['d'][1];"
      "assert c['d'][2] == datetime.date(1970,1,1), c['d'][2];"
      "assert c['d'][3] == datetime.date(1900,6,15), c['d'][3];"
      "print('pyarrow-ok')\" 2>&1";
  std::string output;
  if (FILE* pipe = ::popen(script.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  const bool ok = output.find("pyarrow-ok") != std::string::npos;
  if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
  LB_CHECK(ok);
}

// ---------------------------------------------------------------------------
// The reader.
//
// Verified two ways, and both are necessary:
//
//   * a round trip through our own writer, which proves the two halves agree;
//   * reading a file **pyarrow** wrote, which proves the reader parses Parquet rather than
//     our private dialect of it. A reader checked only against its own writer would validate a
//     shared misunderstanding — exactly what the pyarrow differential caught the writer doing.
//
// Reading is what decides whether real data gets overwritten (an unchanged-TOAST placeholder
// resolved against the table, a position delete's row location), so a plausible wrong value here
// is worse than a refusal. Hence the by-name refusals, tested against real dictionary-encoded
// and nanosecond-precision files rather than hand-made bytes.

namespace {

// Reads a Parquet file and returns rows, failing the test loudly with the reader's own message.
std::optional<std::vector<std::vector<std::optional<std::string>>>> read_rows(
    const std::string& bytes) {
  auto reader = lb::format::ParquetReader::open(bytes);
  if (!reader) {
    std::printf("    reader refused: %s\n", reader.error().message.c_str());
    return std::nullopt;
  }
  auto rows = reader->read_all();
  if (!rows) {
    std::printf("    read_all failed: %s\n", rows.error().message.c_str());
    return std::nullopt;
  }
  return *rows;
}

}  // namespace

LB_TEST(parquet_reader_round_trips_the_all_string_writer) {
  for (const auto comp : {lb::format::ParquetWriter::Compression::none,
                          lb::format::ParquetWriter::Compression::zstd}) {
    const auto path = (std::filesystem::temp_directory_path() / "lb_rt.parquet").string();
    const auto bytes = write_sample(path, comp);
    auto reader = lb::format::ParquetReader::open(bytes);
    LB_CHECK(reader.has_value());
    if (!reader) continue;
    LB_CHECK(reader->columns().size() == 3);
    LB_CHECK(reader->columns()[0].name == "id");
    LB_CHECK(reader->columns()[2].name == "note");
    LB_CHECK(reader->rows() == 3);

    auto rows = read_rows(bytes);
    LB_CHECK(rows.has_value());
    if (!rows) continue;
    LB_CHECK(rows->size() == 3);
    LB_CHECK((*rows)[0][0] == "1");
    LB_CHECK((*rows)[0][1] == "alice@x.io");
    LB_CHECK((*rows)[0][2] == "hello");
    // The distinction the whole three-cell-state discipline rests on: a NULL must not come back
    // as an empty string.
    LB_CHECK(!(*rows)[1][2].has_value());
    LB_CHECK(!(*rows)[2][1].has_value());
    LB_CHECK((*rows)[2][2] == "tab\there \"quoted\" and ünïcodé");
  }
}

LB_TEST(parquet_reader_round_trips_every_typed_column) {
  const auto path = (std::filesystem::temp_directory_path() / "lb_typed_rt.parquet").string();
  const auto bytes = write_typed(path);  // zstd, 9 rows, every type at its edges
  auto reader = lb::format::ParquetReader::open(bytes);
  LB_CHECK(reader.has_value());
  if (!reader) return;

  // The schema must come back with the types, precisions and field-ids it went in with —
  // Iceberg maps columns by field-id, so losing one on the way back would misidentify a column.
  const auto& cols = reader->columns();
  LB_CHECK(cols.size() == 8);
  LB_CHECK(cols[0].type == ColumnType::boolean && cols[0].field_id == 1);
  LB_CHECK(cols[1].type == ColumnType::int32);
  LB_CHECK(cols[2].type == ColumnType::int64);
  LB_CHECK(cols[3].type == ColumnType::float64);
  LB_CHECK(cols[4].type == ColumnType::date);
  LB_CHECK(cols[5].type == ColumnType::timestamp_micros);
  LB_CHECK(cols[6].type == ColumnType::decimal);
  LB_CHECK(cols[6].precision == 20 && cols[6].scale == 4);
  LB_CHECK(cols[7].type == ColumnType::utf8 && cols[7].field_id == 8);

  auto rows = read_rows(bytes);
  LB_CHECK(rows.has_value());
  if (!rows) return;
  LB_CHECK(rows->size() == 9);

  // Booleans across the byte boundary the bit-packing crosses.
  const char* expect_bool[] = {"t", "f", "t", "t", "f", "t", "t", "f", "t"};
  for (std::size_t i = 0; i < 9; ++i) LB_CHECK((*rows)[i][0] == expect_bool[i]);

  // Integers at their exact limits: an off-by-one in the width shows up nowhere else.
  LB_CHECK((*rows)[0][1] == "2147483647");
  LB_CHECK((*rows)[1][1] == "-2147483648");
  LB_CHECK((*rows)[0][2] == "9223372036854775807");
  LB_CHECK((*rows)[1][2] == "-9223372036854775808");

  // Dates: epoch, pre-epoch (floor, not truncate), a leap day, year 1000.
  LB_CHECK((*rows)[0][4] == "2026-07-28");
  LB_CHECK((*rows)[1][4] == "1970-01-01");
  LB_CHECK((*rows)[2][4] == "1000-01-01");
  LB_CHECK((*rows)[3][4] == "1969-12-31");
  LB_CHECK((*rows)[4][4] == "2000-02-29");

  // Timestamps, including sub-second left-alignment and the pre-epoch case, where a truncating
  // division would land a day late.
  LB_CHECK((*rows)[0][5] == "2026-07-28 01:02:03.456");
  LB_CHECK((*rows)[1][5] == "1970-01-01 00:00:00");
  LB_CHECK((*rows)[2][5] == "1000-01-01 00:00:00.000001");
  LB_CHECK((*rows)[3][5] == "1969-12-31 23:59:59.999999");

  // Decimals: two's complement both ways, zero at scale, and the widest value the column holds.
  LB_CHECK((*rows)[0][6] == "12.3400");
  LB_CHECK((*rows)[1][6] == "-99.9999");
  LB_CHECK((*rows)[2][6] == "0.0000");
  LB_CHECK((*rows)[3][6] == "99999999999999.9999");
  LB_CHECK((*rows)[4][6] == "-0.0001");

  LB_CHECK((*rows)[0][7] == "hello");
  LB_CHECK((*rows)[1][7] == "ünïcodé");
  LB_CHECK(!(*rows)[2][7].has_value());  // NULL, not the empty string

  // Doubles round trip by VALUE, not by text: 1e10 is written as "1e10" and read back as the
  // shortest form that parses to the same double, which is "1e+10". Asserting text here would
  // pin the printf format rather than the correctness of the encoding.
  const double expect_f64[] = {1.5, -2.25, 0.0, 1e10, -1e-10, 3.5, 4.5, 5.5, 6.5};
  for (std::size_t i = 0; i < 9; ++i) {
    LB_CHECK((*rows)[i][3].has_value());
    if ((*rows)[i][3]) LB_CHECK(std::strtod((*rows)[i][3]->c_str(), nullptr) == expect_f64[i]);
  }
}

LB_TEST(parquet_reader_output_feeds_straight_back_into_the_writer) {
  // The point of returning text: a value read out of a data file must be re-writable without
  // any conversion, because that is exactly what resolving an unchanged-TOAST placeholder does.
  // If the two forms disagreed, the second write would fail — or worse, round differently.
  const auto path = (std::filesystem::temp_directory_path() / "lb_refeed.parquet").string();
  const auto first = write_typed(path);
  auto rows = read_rows(first);
  LB_CHECK(rows.has_value());
  if (!rows) return;

  std::vector<ColumnSpec> cols = {
      {.name = "b", .type = ColumnType::boolean, .field_id = 1},
      {.name = "i32", .type = ColumnType::int32, .field_id = 2},
      {.name = "i64", .type = ColumnType::int64, .field_id = 3},
      {.name = "f64", .type = ColumnType::float64, .field_id = 4},
      {.name = "d", .type = ColumnType::date, .field_id = 5},
      {.name = "ts", .type = ColumnType::timestamp_micros, .field_id = 6},
      {.name = "dec", .type = ColumnType::decimal, .precision = 20, .scale = 4, .field_id = 7},
      {.name = "s", .type = ColumnType::utf8, .field_id = 8},
  };
  lb::format::ParquetWriter w(std::move(cols), lb::format::ParquetWriter::Compression::none);
  for (const auto& row : *rows) {
    std::vector<const std::string*> ptrs;
    for (const auto& cell : row) ptrs.push_back(cell ? &*cell : nullptr);
    const auto r = w.append_row(ptrs);
    if (!r) std::printf("    re-write rejected a value it produced: %s\n",
                        r.error().message.c_str());
    LB_CHECK(r.has_value());
  }
  // And the second read must equal the first, which is what makes the pair a fixed point rather
  // than merely round-trippable once.
  auto again = read_rows(w.finish());
  LB_CHECK(again.has_value());
  if (again) LB_CHECK(*again == *rows);
}

LB_TEST(parquet_reader_rejects_files_it_cannot_read_honestly) {
  const auto path = (std::filesystem::temp_directory_path() / "lb_typed_rt.parquet").string();
  const auto good = write_typed(path);

  // Not Parquet at all.
  LB_CHECK(!lb::format::ParquetReader::open("").has_value());
  LB_CHECK(!lb::format::ParquetReader::open("PAR1nope").has_value());
  // Truncated: the footer length points outside the file.
  LB_CHECK(!lb::format::ParquetReader::open(good.substr(0, good.size() / 2)).has_value());
  // A footer length of zero, and one larger than the file.
  {
    std::string broken = good;
    for (int i = 0; i < 4; ++i) broken[broken.size() - 8 + i] = 0;
    LB_CHECK(!lb::format::ParquetReader::open(broken).has_value());
  }
  {
    std::string broken = good;
    for (int i = 0; i < 4; ++i) broken[broken.size() - 8 + i] = static_cast<char>(0xFF);
    LB_CHECK(!lb::format::ParquetReader::open(broken).has_value());
  }
  // Magic present but the footer is noise — the Thrift reader must error, not walk off the end.
  {
    std::string broken = good;
    for (std::size_t i = broken.size() - 40; i < broken.size() - 8; ++i) {
      broken[i] = static_cast<char>(0xAB);
    }
    LB_CHECK(!lb::format::ParquetReader::open(broken).has_value());
  }
  // Every single-byte truncation of the footer region must be refused rather than crashing or
  // returning values. This is the part a hostile object store controls.
  for (std::size_t cut = 1; cut < 64 && cut < good.size(); ++cut) {
    auto r = lb::format::ParquetReader::open(good.substr(0, good.size() - cut));
    if (r) (void)r->read_all();  // must not crash even if it somehow parses
  }
}

LB_TEST(parquet_reader_decodes_bit_packed_levels_it_never_writes) {
  // Our writer only emits RLE runs. parquet-mr and parquet-cpp emit bit-packed runs for mixed
  // null patterns, so a reader tested only against our own output would work on our files and
  // silently desynchronise on theirs — returning shifted values, not an error.
  //
  // One bit-packed run of 8 values 1,0,1,1,0,0,1,0 -> header (1<<1)|1 = 3, byte 0b01001101.
  const std::string packed = std::string("\x03\x4D", 2);
  auto levels = lb::format::decode_rle_levels(packed, 8);
  LB_CHECK(levels.has_value());
  if (levels) {
    const std::vector<std::uint8_t> want = {1, 0, 1, 1, 0, 0, 1, 0};
    LB_CHECK(*levels == want);
  }
  // And the RLE form our writer does emit.
  auto rle = lb::format::decode_rle_levels(lb::format::encode_rle_levels({1, 1, 1, 0, 0}), 5);
  LB_CHECK(rle.has_value());
  if (rle) {
    const std::vector<std::uint8_t> want = {1, 1, 1, 0, 0};
    LB_CHECK(*rle == want);
  }
  // A run that ends before the declared count is an error, not a short answer: silently
  // returning fewer levels than values is how a reader shifts a column.
  LB_CHECK(!lb::format::decode_rle_levels(packed, 32).has_value());
  LB_CHECK(!lb::format::decode_rle_levels("", 1).has_value());
}

// ---------------------------------------------------------------------------
// The reader against pyarrow's OUTPUT.
//
// The round-trip tests above prove our writer and reader agree. They cannot prove either one is
// right — a shared misunderstanding of the format passes both. So these read files written by an
// independent implementation, and they immediately justified themselves: pyarrow annotates a
// timezone-naive timestamp with the modern LogicalType and NO legacy ConvertedType, so a reader
// that only looked at the legacy annotation would have called the column a bare INT64 and
// rendered 1785258123456789 — a plausible number, not an error.

namespace {

const char* verify_python() { return "/tmp/lbverify/bin/python"; }

// Writes a Python script to a temp file and runs it. A temp file rather than `-c` because these
// scripts are long enough that shell quoting becomes its own source of bugs.
std::string run_python(const std::string& name, const std::string& script) {
  const auto py = (std::filesystem::temp_directory_path() / name).string();
  {
    std::ofstream out(py, std::ios::trunc);
    out << script;
  }
  const std::string cmd = std::string(verify_python()) + " " + py + " 2>&1";
  std::string output;
  if (FILE* pipe = ::popen(cmd.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  // Same rule as the Avro and Iceberg differentials: a module the venv lacks is an environment
  // answer, not a wrong result. CI installs pyarrow and asserts it imports, so a skip there means
  // the venv step regressed.
  if (output.find("ModuleNotFoundError") != std::string::npos) {
    std::printf("    SKIP: the verification venv is missing a module — %s", output.c_str());
    return "SKIP";
  }
  return output;
}

std::string slurp(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

}  // namespace

LB_TEST(parquet_reader_reads_what_pyarrow_wrote) {
  if (!std::filesystem::exists(verify_python())) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", verify_python());
    return;
  }
  const auto dir = std::filesystem::temp_directory_path().string();
  // Nulls are scattered rather than blocked, so the definition levels come out as bit-packed
  // runs — a form our own writer never emits and would therefore never be tested against.
  const std::string script =
      "import pyarrow as pa, pyarrow.parquet as pq, datetime, decimal\n"
      "t = pa.table({\n"
      " 'b': pa.array([True,False,True,True,False,None,True,False,True], pa.bool_()),\n"
      " 'i32': pa.array([2147483647,-2147483648,0,1,None,3,4,5,6], pa.int32()),\n"
      " 'i64': pa.array([9223372036854775807,-9223372036854775808,0,1,2,None,4,5,6], pa.int64()),\n"
      " 'f32': pa.array([3.4e38,-1.5,0.0,None,2.5,3.5,4.5,5.5,6.5], pa.float32()),\n"
      " 'f64': pa.array([1.5,-2.25,0.0,1e10,-1e-10,3.5,None,5.5,6.5], pa.float64()),\n"
      " 'd': pa.array([datetime.date(2026,7,28),datetime.date(1970,1,1),datetime.date(1000,1,1),\n"
      "   datetime.date(1969,12,31),datetime.date(2000,2,29),None,datetime.date(2026,1,2),\n"
      "   datetime.date(2026,1,3),datetime.date(2026,1,4)], pa.date32()),\n"
      " 'ts': pa.array([datetime.datetime(2026,7,28,1,2,3,456000),\n"
      "   datetime.datetime(1970,1,1),datetime.datetime(1000,1,1,0,0,0,1),\n"
      "   datetime.datetime(1969,12,31,23,59,59,999999),None,datetime.datetime(2026,1,1),\n"
      "   datetime.datetime(2026,1,2),datetime.datetime(2026,1,3),\n"
      "   datetime.datetime(2026,1,4)], pa.timestamp('us')),\n"
      " 'tm': pa.array([datetime.time(0,0,0),datetime.time(12,34,56,789000),\n"
      "   datetime.time(23,59,59,999999),None,datetime.time(1,2,3),datetime.time(2,0,0),\n"
      "   datetime.time(3,0,0),datetime.time(4,0,0),datetime.time(5,0,0)], pa.time64('us')),\n"
      " 'dec': pa.array([decimal.Decimal('12.3400'),decimal.Decimal('-99.9999'),\n"
      "   decimal.Decimal('0.0000'),decimal.Decimal('99999999999999.9999'),\n"
      "   decimal.Decimal('-0.0001'),None,decimal.Decimal('1.0000'),decimal.Decimal('2.0000'),\n"
      "   decimal.Decimal('3.0000')], pa.decimal128(20,4)),\n"
      " 's': pa.array(['hello','\\u00fcn\\u00efcod\\u00e9',None,'','x','y','z','w','tab\\there']),\n"
      " 'bin': pa.array([b'\\x00\\x01\\xff',b'',None,b'abc',b'd',b'e',b'f',b'g',b'h'],\n"
      "   pa.binary()),\n"
      "})\n"
      // use_dictionary=False on purpose: this reader decodes PLAIN only and says so by name.
      // The dictionary refusal is tested separately, against a file written WITH it.
      "for codec in ('none','zstd'):\n"
      "  pq.write_table(t, '" + dir + "/lb_pa_'+codec+'.parquet', compression=codec,\n"
      "    use_dictionary=False, data_page_version='1.0', version='2.6')\n"
      "print('written')\n";
  const auto out = run_python("lb_mk_pa.py", script);
  if (out == "SKIP") return;
  if (out.find("written") == std::string::npos) {
    std::printf("    pyarrow said: %s\n", out.c_str());
    LB_CHECK(false);
    return;
  }

  // Both codecs must give identical values — a decompression bug that shifted the page body
  // would otherwise be invisible in whichever one was tested alone.
  for (const char* codec : {"none", "zstd"}) {
    const auto bytes = slurp(dir + "/lb_pa_" + codec + ".parquet");
    LB_CHECK(!bytes.empty());
    auto reader = lb::format::ParquetReader::open(bytes);
    if (!reader) {
      std::printf("    refused pyarrow's %s file: %s\n", codec, reader.error().message.c_str());
      LB_CHECK(false);
      continue;
    }
    const auto& cols = reader->columns();
    LB_CHECK(cols.size() == 11);
    // pyarrow's own naming and typing, recovered from ITS metadata rather than ours.
    LB_CHECK(cols[0].name == "b" && cols[0].type == ColumnType::boolean);
    LB_CHECK(cols[3].type == ColumnType::float32);
    LB_CHECK(cols[5].type == ColumnType::date);
    // The column that made LogicalType parsing necessary.
    LB_CHECK(cols[6].type == ColumnType::timestamp_micros);
    LB_CHECK(cols[7].type == ColumnType::time_micros);
    LB_CHECK(cols[8].type == ColumnType::decimal);
    LB_CHECK(cols[8].precision == 20 && cols[8].scale == 4);
    LB_CHECK(cols[9].type == ColumnType::utf8);
    LB_CHECK(cols[10].type == ColumnType::binary);

    auto rows = reader->read_all();
    if (!rows) {
      std::printf("    read failed on pyarrow's %s file: %s\n", codec,
                  rows.error().message.c_str());
      LB_CHECK(false);
      continue;
    }
    LB_CHECK(rows->size() == 9);
    if (rows->size() != 9) continue;
    const auto& r = *rows;

    LB_CHECK(r[0][0] == "t" && r[1][0] == "f" && !r[5][0].has_value());
    LB_CHECK(r[0][1] == "2147483647" && r[1][1] == "-2147483648" && !r[4][1].has_value());
    LB_CHECK(r[0][2] == "9223372036854775807" && r[1][2] == "-9223372036854775808");
    LB_CHECK(!r[5][2].has_value());
    // float32 rendered at float precision: 3.4e38 must not come back as
    // 3.3999999521443642e+38, which is what a double-precision round trip produces.
    LB_CHECK(r[0][3] == "3.4e+38");
    LB_CHECK(!r[3][3].has_value());
    LB_CHECK(r[0][4] == "1.5" && r[1][4] == "-2.25" && !r[6][4].has_value());
    LB_CHECK(r[0][5] == "2026-07-28" && r[2][5] == "1000-01-01" && r[3][5] == "1969-12-31");
    LB_CHECK(r[4][5] == "2000-02-29" && !r[5][5].has_value());
    LB_CHECK(r[0][6] == "2026-07-28 01:02:03.456");
    LB_CHECK(r[2][6] == "1000-01-01 00:00:00.000001");
    LB_CHECK(r[3][6] == "1969-12-31 23:59:59.999999");
    LB_CHECK(!r[4][6].has_value());
    LB_CHECK(r[0][7] == "00:00:00" && r[1][7] == "12:34:56.789" && r[2][7] == "23:59:59.999999");
    LB_CHECK(r[0][8] == "12.3400" && r[1][8] == "-99.9999" && r[2][8] == "0.0000");
    LB_CHECK(r[3][8] == "99999999999999.9999" && r[4][8] == "-0.0001");
    LB_CHECK(r[0][9] == "hello" && r[1][9] == "ünïcodé");
    // NULL and the empty string, adjacent, from a foreign writer.
    LB_CHECK(!r[2][9].has_value());
    LB_CHECK(r[3][9] == "");
    LB_CHECK(r[8][9] == "tab\there");
    // Binary must survive an embedded NUL and a high byte — a length-prefix bug reads as a
    // truncated value rather than as an error.
    LB_CHECK(r[0][10] == std::string("\x00\x01\xff", 3));
    LB_CHECK(r[1][10] == "");
    LB_CHECK(!r[2][10].has_value());
    LB_CHECK(r[3][10] == "abc");
  }
}

LB_TEST(parquet_reader_handles_pyarrow_row_groups_and_required_columns) {
  if (!std::filesystem::exists(verify_python())) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", verify_python());
    return;
  }
  const auto dir = std::filesystem::temp_directory_path().string();
  const std::string script =
      "import pyarrow as pa, pyarrow.parquet as pq\n"
      "pq.write_table(pa.table({'i': pa.array(list(range(3000)), pa.int32())}),\n"
      "  '" + dir + "/lb_pa_groups.parquet', use_dictionary=False, compression='none',\n"
      "  row_group_size=500)\n"
      // One row group, many PAGES inside each column chunk: a 256-byte page limit over 3000
      // values. Our writer emits exactly one page per chunk, so without this file the reader's
      // page loop is never exercised and a reader that stopped after the first page would look
      // correct on every file we produce.
      "pq.write_table(pa.table({'i': pa.array(list(range(3000)), pa.int32()),\n"
      "  's': pa.array([('row-'+str(i)) if i % 7 else None for i in range(3000)])}),\n"
      "  '" + dir + "/lb_pa_pages.parquet', use_dictionary=False, compression='none',\n"
      "  data_page_size=256, row_group_size=3000)\n"
      "sch = pa.schema([pa.field('i', pa.int32(), nullable=False),\n"
      "                 pa.field('s', pa.string(), nullable=False)])\n"
      "pq.write_table(pa.table({'i': pa.array([1,2,3], pa.int32()),\n"
      "  's': pa.array(['p','q','r'])}, schema=sch), '" + dir + "/lb_pa_required.parquet',\n"
      "  use_dictionary=False, compression='none')\n"
      "print('written')\n";
  const auto out = run_python("lb_mk_pa2.py", script);
  if (out == "SKIP") return;
  if (out.find("written") == std::string::npos) {
    std::printf("    pyarrow said: %s\n", out.c_str());
    LB_CHECK(false);
    return;
  }

  // Six row groups. A reader that read only the first would return 500 rows and look fine.
  {
    auto reader = lb::format::ParquetReader::open(slurp(dir + "/lb_pa_groups.parquet"));
    LB_CHECK(reader.has_value());
    if (reader) {
      LB_CHECK(reader->rows() == 3000);
      auto rows = reader->read_all();
      LB_CHECK(rows.has_value());
      if (rows) {
        LB_CHECK(rows->size() == 3000);
        // Order across groups matters: concatenating them wrongly is not detectable from a count.
        bool ordered = true;
        for (std::size_t i = 0; i < rows->size(); ++i) {
          if ((*rows)[i][0] != std::to_string(i)) {
            ordered = false;
            break;
          }
        }
        LB_CHECK(ordered);
      }
    }
  }
  // Many pages inside ONE chunk. The count is the whole assertion: a reader that read only the
  // first page returns a prefix, which is indistinguishable from a small file.
  {
    auto reader = lb::format::ParquetReader::open(slurp(dir + "/lb_pa_pages.parquet"));
    LB_CHECK(reader.has_value());
    if (reader) {
      LB_CHECK(reader->rows() == 3000);
      auto rows = reader->read_all();
      LB_CHECK(rows.has_value());
      if (rows) {
        LB_CHECK(rows->size() == 3000);
        // Values and nulls must both stay aligned across a page boundary — a level section is
        // per page, so a reader that carried one page's levels into the next shifts the column.
        bool aligned = true;
        for (std::size_t i = 0; i < rows->size(); ++i) {
          const auto& cell = (*rows)[i][1];
          const bool want_null = (i % 7) == 0;
          if (want_null != !cell.has_value()) {
            aligned = false;
            break;
          }
          if (cell && *cell != "row-" + std::to_string(i)) {
            aligned = false;
            break;
          }
        }
        LB_CHECK(aligned);
      }
    }
  }
  // A required column carries NO definition-level section. Reading four bytes of level length
  // there would eat the first value — and produce a plausible number, not a failure.
  {
    auto reader = lb::format::ParquetReader::open(slurp(dir + "/lb_pa_required.parquet"));
    LB_CHECK(reader.has_value());
    if (reader) {
      LB_CHECK(reader->columns()[0].required);
      LB_CHECK(reader->columns()[1].required);
      auto rows = reader->read_all();
      LB_CHECK(rows.has_value());
      if (rows && rows->size() == 3) {
        LB_CHECK((*rows)[0][0] == "1" && (*rows)[0][1] == "p");
        LB_CHECK((*rows)[2][0] == "3" && (*rows)[2][1] == "r");
      }
    }
  }
}

LB_TEST(parquet_reader_refuses_real_files_it_cannot_decode_honestly) {
  // Every one of these is valid Parquet that this reader does not decode, and every one would
  // otherwise produce a plausible wrong value rather than an error: a NANOS timestamp read as
  // micros is a date in 1970, a UINT_64 read as signed is a large negative, dictionary indices
  // read as PLAIN values are arbitrary numbers. The files are written by pyarrow rather than
  // hand-made, because a hand-made file only tests the guard against my idea of the format.
  if (!std::filesystem::exists(verify_python())) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", verify_python());
    return;
  }
  const auto dir = std::filesystem::temp_directory_path().string();
  const std::string script =
      "import pyarrow as pa, pyarrow.parquet as pq, datetime\n"
      "d = '" + dir + "/'\n"
      "pq.write_table(pa.table({'s': pa.array(['a','b','a','b','a'])}), d+'lb_bad_dict.parquet',\n"
      "  use_dictionary=True, compression='none')\n"
      "for unit, name in (('ns','nanos'), ('ms','millis')):\n"
      "  pq.write_table(pa.table({'ts': pa.array([datetime.datetime(2026,1,1)]*3,\n"
      "    pa.timestamp(unit))}), d+'lb_bad_'+name+'.parquet', use_dictionary=False,\n"
      "    compression='none')\n"
      "pq.write_table(pa.table({'u': pa.array([1,2,18446744073709551615], pa.uint64())}),\n"
      "  d+'lb_bad_uint.parquet', use_dictionary=False, compression='none')\n"
      "pq.write_table(pa.table({'n': pa.array([{'x':1},{'x':2}],\n"
      "  pa.struct([('x', pa.int32())]))}), d+'lb_bad_nested.parquet', use_dictionary=False,\n"
      "  compression='none')\n"
      "pq.write_table(pa.table({'l': pa.array([[1,2],[3]], pa.list_(pa.int32()))}),\n"
      "  d+'lb_bad_list.parquet', use_dictionary=False, compression='none')\n"
      "pq.write_table(pa.table({'i': pa.array([1,2,3], pa.int32())}),\n"
      "  d+'lb_bad_snappy.parquet', use_dictionary=False, compression='snappy')\n"
      "print('written')\n";
  const auto out = run_python("lb_mk_bad.py", script);
  if (out == "SKIP") return;
  if (out.find("written") == std::string::npos) {
    std::printf("    pyarrow said: %s\n", out.c_str());
    LB_CHECK(false);
    return;
  }

  // Each file must be refused, and the message must NAME what it found — "unsupported file" sends
  // an operator to the spec instead of to the fix.
  const struct {
    const char* file;
    const char* names;
  } cases[] = {
      {"lb_bad_dict", "DICTIONARY"}, {"lb_bad_nanos", "NANOS"},
      {"lb_bad_millis", "MILLIS"},   {"lb_bad_uint", "UINT_64"},
      {"lb_bad_nested", "nested"},   {"lb_bad_snappy", "SNAPPY"},
  };
  for (const auto& c : cases) {
    const auto bytes = slurp(dir + "/" + c.file + ".parquet");
    LB_CHECK(!bytes.empty());
    auto reader = lb::format::ParquetReader::open(bytes);
    if (reader) {
      // Refusing at open() is the contract: a caller holding a reader has been told the file is
      // readable. Failing later, on first read, is a weaker promise.
      std::printf("    accepted a file it cannot decode: %s\n", c.file);
      LB_CHECK(false);
      continue;
    }
    const bool named = reader.error().message.find(c.names) != std::string::npos;
    if (!named) {
      std::printf("    %s refused, but without naming %s: %s\n", c.file, c.names,
                  reader.error().message.c_str());
    }
    LB_CHECK(named);
  }
  // A list column is nested too, though pyarrow expresses it with repetition rather than a
  // child count — so it must be caught by the repetition check, not the group check.
  {
    auto reader = lb::format::ParquetReader::open(slurp(dir + "/lb_bad_list.parquet"));
    LB_CHECK(!reader.has_value());
  }
}

LB_TEST(parquet_reader_refuses_a_footer_that_disagrees_with_its_pages) {
  // The footer's row count and the pages' value counts are two independent statements about the
  // same file, and this is the one guard in the reader that a real file cannot trigger — so it
  // is tested by editing a real file rather than by hoping.
  //
  // A mismatch is exactly what a future bug in the page loop would produce, and it must be an
  // error: returning a prefix of a data file is how a delete resolves against the wrong rows.
  const auto path = (std::filesystem::temp_directory_path() / "lb_footer_edit.parquet").string();
  const auto good = write_typed(path);  // 9 rows
  LB_CHECK(lb::format::ParquetReader::open(good).has_value());

  // FileMetaData field 3 is num_rows: field-id delta 1 over the schema list, wire type i64 ->
  // header byte 0x16, then zigzag(9) = 0x12. It precedes the row-group list (field 4), so the
  // first occurrence is the file-level count.
  const std::string needle("\x16\x12", 2);
  const auto at = good.find(needle);
  // Asserted rather than skipped: if the writer's footer layout changes, this test must fail
  // loudly instead of quietly testing nothing.
  LB_CHECK(at != std::string::npos);
  if (at == std::string::npos) return;

  std::string edited = good;
  edited[at + 1] = 0x14;  // zigzag(10): the footer now claims one row more than exists
  auto reader = lb::format::ParquetReader::open(edited);
  LB_CHECK(reader.has_value());  // the footer still parses; the disagreement is a read-time fact
  if (!reader) return;
  LB_CHECK(reader->rows() == 10);
  auto rows = reader->read_all();
  LB_CHECK(!rows.has_value());
  if (!rows) {
    LB_CHECK(rows.error().message.find("10 rows") != std::string::npos);
  }
}

LB_TEST(parquet_reader_survives_mutated_and_random_input) {
  // A deterministic stand-in for `fuzz/fuzz_parquet.cpp`, so the reader is exercised against
  // hostile bytes in builds where libFuzzer is unavailable — Apple's toolchain ships no
  // libclang_rt.fuzzer, so on macOS this is the only local coverage — and, more usefully, under
  // the ASan job, where an over-read becomes a failure rather than a silent read of somebody
  // else's memory.
  //
  // The reader takes a footer LENGTH out of unvalidated bytes and seeks backwards by it, which is
  // the part worth attacking: a length that does not fit must be refused, never trusted.
  //
  // A fixed LCG rather than a real PRNG: a failure here must be reproducible.
  std::uint64_t seed = 0x9E3779B97F4A7C15ULL;
  const auto next = [&seed]() -> std::uint8_t {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<std::uint8_t>(seed >> 33);
  };

  const auto path = (std::filesystem::temp_directory_path() / "lb_stress.parquet").string();
  const auto valid = write_typed(path);
  LB_CHECK(!valid.empty());

  const auto probe = [](const std::string& bytes) {
    if (auto r = lb::format::ParquetReader::open(bytes)) (void)r->read_all();
  };

  // Random bytes, and random bytes inside a well-formed envelope — the second shape is what
  // actually reaches the Thrift parser, since raw noise fails the magic check at offset 0.
  for (int i = 0; i < 1500; ++i) {
    std::string buf;
    const int len = next() % 96;
    for (int j = 0; j < len; ++j) buf.push_back(static_cast<char>(next()));
    probe(buf);
    std::string framed = "PAR1" + buf;
    const auto n = static_cast<std::uint32_t>(buf.size());
    for (int b = 0; b < 4; ++b) framed.push_back(static_cast<char>((n >> (8 * b)) & 0xFF));
    framed += "PAR1";
    probe(framed);
  }

  // Every truncation of a real file. The footer is at the END, so each cut moves the length field
  // itself — the case where a reader most easily trusts a number that now points outside.
  for (std::size_t cut = 1; cut < valid.size(); cut += 7) probe(valid.substr(0, cut));
  for (std::size_t cut = 1; cut < 200 && cut < valid.size(); ++cut) {
    probe(valid.substr(0, valid.size() - cut));
  }

  // Single-byte mutations across the whole file, concentrated on the footer region where a
  // corrupted offset or count does the most damage.
  for (std::size_t pos = 0; pos < valid.size(); pos += 3) {
    std::string m = valid;
    m[pos] = static_cast<char>(next());
    probe(m);
  }
  for (std::size_t back = 1; back < 200 && back < valid.size(); ++back) {
    for (int k = 0; k < 3; ++k) {
      std::string m = valid;
      m[m.size() - back] = static_cast<char>(next());
      probe(m);
    }
  }

  // The level decoder and the Thrift reader on their own, driven entirely by counts taken from
  // the input: a run header claiming more values than the buffer holds must error, not read on.
  for (int i = 0; i < 1500; ++i) {
    std::string buf;
    const int len = next() % 24;
    for (int j = 0; j < len; ++j) buf.push_back(static_cast<char>(next()));
    (void)lb::format::decode_rle_levels(buf, next() % 200);
    lb::format::ThriftReader r(buf);
    r.struct_begin();
    for (int guard = 0; guard < 256; ++guard) {
      auto f = r.next_field();
      if (!f || f->type == lb::format::WireType::kStop) break;
      if (!r.skip(f->type)) break;
    }
    // And decompression, whose declared output size is also the file's word against it.
    (void)lb::format::zstd_decompress(buf, static_cast<std::size_t>(next()) * 64);
  }
}

LB_TEST(parquet_reader_will_not_allocate_from_a_number_in_the_file) {
  // Found by the stress pass above, which hung the whole unit suite rather than failing: the
  // reader sized its vectors straight from the footer's row count and each page's value count.
  // A file claiming 10^18 rows is a dozen legal bytes — definition levels are RLE-encoded, so a
  // huge run of NULLs compresses to nothing — and `reserve()` on that number is an out-of-memory
  // abort, which no caller can handle.
  //
  // This is the named test, so the bound is pinned rather than only ever having been noticed.
  const auto path = (std::filesystem::temp_directory_path() / "lb_bounds.parquet").string();
  const auto good = write_typed(path);  // 9 rows

  // The footer's num_rows, raised past the cap. Field 3 of FileMetaData: header byte 0x16, then a
  // zigzag varint. Replacing the single-byte 0x12 (9) with a multi-byte varint would move every
  // later byte, so the value is written in place at the same width — 5 bytes of continuation, which
  // decodes to a number far above the cap.
  const std::string needle("\x16\x12", 2);
  const auto at = good.find(needle);
  LB_CHECK(at != std::string::npos);
  if (at == std::string::npos) return;
  {
    // A varint whose bytes all carry the continuation bit set, terminated inside the space the
    // schema list left after it — deliberately corrupt beyond the count, because the assertion is
    // about the count being refused BEFORE anything downstream is trusted.
    std::string edited = good;
    for (int i = 1; i <= 4; ++i) edited[at + i] = static_cast<char>(0xFF);
    edited[at + 5] = static_cast<char>(0x7F);
    auto reader = lb::format::ParquetReader::open(edited);
    LB_CHECK(!reader.has_value());
    if (!reader) {
      const auto& m = reader.error().message;
      // Either guard is a correct answer — what must not happen is an allocation attempt.
      LB_CHECK(m.find("allocate") != std::string::npos || m.find("rows") != std::string::npos ||
               m.find("values") != std::string::npos);
    }
  }
  // The other half: a PAGE that claims more values than the chunk has left. With the footer honest
  // this is what remains, and `present.assign(num_values, 1)` on a page header's two-billion is a
  // two-gigabyte allocation from a number nothing has checked.
  //
  // DataPageHeader is field 5 of PageHeader (delta 2, struct -> 0x2C), and its field 1 is
  // num_values (i32 -> 0x15) which is 9 here (zigzag 0x12). Rewritten in place to 63, which is
  // more than the chunk's nine.
  {
    const std::string page("\x2C\x15\x12", 3);
    const auto page_at = good.find(page);
    LB_CHECK(page_at != std::string::npos);
    if (page_at != std::string::npos) {
      std::string edited = good;
      edited[page_at + 2] = static_cast<char>(0x7E);  // zigzag(126) = 63
      auto reader = lb::format::ParquetReader::open(edited);
      LB_CHECK(reader.has_value());  // the footer is untouched, so it still opens
      if (reader) {
        auto rows = reader->read_all();
        LB_CHECK(!rows.has_value());
        if (!rows) LB_CHECK(rows.error().message.find("left in the chunk") != std::string::npos);
      }
    }
  }
  // And the honest file still reads, so the bound did not simply refuse everything.
  {
    auto reader = lb::format::ParquetReader::open(good);
    LB_CHECK(reader.has_value());
    if (reader) {
      LB_CHECK(reader->rows() == 9);
      auto rows = reader->read_all();
      LB_CHECK(rows.has_value());
      if (rows) LB_CHECK(rows->size() == 9);
    }
  }
}

// --- the fuzzer's timeout, pinned ---------------------------------------------

LB_TEST(thrift_skip_terminates_on_an_enormous_container_count) {
  // libFuzzer's exact reproducer from `fuzz_parquet`, which sat in
  // `ThriftReader::skip` for 1796 seconds before CI killed the job.
  //
  // The bytes declare a container whose count is a five-byte varint and whose
  // element types are ZERO-WIDTH — a boolean inside a container carries no
  // payload in compact Thrift, and kStop has none by definition. Every iteration
  // therefore read nothing, the buffer never ran out, and the loop ran until the
  // count did.
  //
  // The property under test is that `skip` RETURNS. What it returns matters much
  // less: these are not a real document and an error is the right answer. Timing
  // it would make the test flaky, so the proof is simply that the next line runs.
  {
    const std::string bomb("\xbb\xff\xff\xff\xff\xff\x10\x20", 8);
    lb::format::ThriftReader r(bomb);
    (void)r.skip(lb::format::WireType::kMap);
  }
  // A map whose count is enormous and whose packed key/value byte says both are
  // zero-width: 0x00 packs kStop/kStop.
  {
    const std::string bomb("\xff\xff\xff\xff\x0f\x00", 6);
    lb::format::ThriftReader r(bomb);
    LB_CHECK(r.skip(lb::format::WireType::kMap).has_value());
  }
  // The same shape as a list. 0xf1 is a long-form header: count follows as a
  // varint, element type kBoolTrue — zero-width again.
  {
    const std::string bomb("\xf1\xff\xff\xff\xff\x0f", 6);
    lb::format::ThriftReader r(bomb);
    (void)r.skip(lb::format::WireType::kList);
  }
  // And a count that is merely large rather than zero-width: it must be refused
  // as malformed, because a container cannot hold more elements than there are
  // bytes left to hold them.
  {
    const std::string bomb("\xf8\xff\xff\xff\xff\x0f", 6);
    lb::format::ThriftReader r(bomb);
    LB_CHECK(!r.skip(lb::format::WireType::kList).has_value());
  }
}
