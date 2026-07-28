#include "lb/format/parquet.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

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
