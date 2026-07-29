// The Avro writer, checked against fastavro.
//
// Avro is the format where a bug is most likely to be invisible. It has no fixed-width
// integers, so a value's on-wire length depends on the value; it carries no field names, so
// everything is positional; and a nullable field is a union whose branch index precedes the
// value. Every one of those means a mistake decodes into *plausible data* rather than a
// failure. So the authority here is Python's `fastavro` — an independent implementation —
// reading the file back and being asked what it sees.
//
// The values are picked for the encodings that break naive writers: zigzag at the boundaries
// where the varint grows a byte, negatives (zigzag's whole reason), nulls interleaved with
// present values in the same column so a wrong branch index shows up as a shift, an empty
// string next to a null so the two cannot be conflated, and a nested array written through
// the `encoded` escape hatch.

#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <vector>

#include "lb/format/avro.hpp"
#include "lb_test.hpp"

namespace {

using lb::format::AvroField;
using lb::format::AvroType;
using lb::format::AvroWriter;

// Runs a Python snippet with fastavro and returns its stdout.
std::string run_python(const std::string& body) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) return "SKIP";
  const std::string cmd = std::string(python) + " -c \"" + body + "\" 2>&1";
  std::string out;
  if (FILE* pipe = ::popen(cmd.c_str(), "r")) {
    char buf[1024];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) out += buf;
    ::pclose(pipe);
  }
// A module the venv does not have is an ENVIRONMENT answer, not a differential failure. Skipped
  // loudly rather than failed, so a machine without it is not blocked — and CI installs every one of
  // them AND asserts they import, so a skip there would mean the venv step regressed rather than
  // that the check is optional.
  if (out.find("ModuleNotFoundError") != std::string::npos) {
    std::printf("    SKIP: the verification venv is missing a module — %s", out.c_str());
    return "SKIP";
  }
  return out;
}

std::string write_file(const std::string& name, const std::string& bytes) {
  const auto path = (std::filesystem::temp_directory_path() / name).string();
  std::ofstream out(path, std::ios::binary);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  return path;
}

}  // namespace

LB_TEST(avro_zigzag_matches_the_documented_mapping) {
  // The mapping the spec gives, and the boundaries where the varint grows a byte. An
  // off-by-one here shortens or lengthens every integer in a manifest.
  const auto hex = [](const std::string& s) {
    std::string out;
    for (const unsigned char c : s) {
      char buf[4];
      std::snprintf(buf, sizeof(buf), "%02x", c);
      out += buf;
    }
    return out;
  };
  LB_CHECK(hex(lb::format::avro_zigzag(0)) == "00");
  LB_CHECK(hex(lb::format::avro_zigzag(-1)) == "01");
  LB_CHECK(hex(lb::format::avro_zigzag(1)) == "02");
  LB_CHECK(hex(lb::format::avro_zigzag(-2)) == "03");
  LB_CHECK(hex(lb::format::avro_zigzag(2)) == "04");
  // 63 -> 126 fits one byte; 64 -> 128 needs two.
  LB_CHECK(hex(lb::format::avro_zigzag(63)) == "7e");
  LB_CHECK(hex(lb::format::avro_zigzag(64)) == "8001");
  LB_CHECK(hex(lb::format::avro_zigzag(-64)) == "7f");
  LB_CHECK(hex(lb::format::avro_zigzag(-65)) == "8101");
  // The extremes, where a wrong shift or an unsigned/signed slip is visible.
  LB_CHECK(hex(lb::format::avro_zigzag(9223372036854775807LL)) ==
           "feffffffffffffffff01");
  LB_CHECK(hex(lb::format::avro_zigzag(-9223372036854775807LL - 1)) ==
           "ffffffffffffffffff01");
}

LB_TEST(avro_nullable_schema_puts_null_first) {
  // The null branch must be index 0. Iceberg writes them this way, and a reader that assumes
  // the order reads every value as the wrong branch — which decodes rather than failing.
  std::vector<AvroField> fields = {
      {.name = "a", .type = AvroType::int64, .nullable = true, .field_id = 1},
      {.name = "b", .type = AvroType::string, .nullable = false, .field_id = 2},
  };
  const auto json = lb::format::avro_schema_json("m", fields);
  LB_CHECK(json.find(R"("type":["null","long"])") != std::string::npos);
  // A non-nullable field is the bare type, not a one-branch union.
  LB_CHECK(json.find(R"({"name":"b","type":"string","field-id":2})") != std::string::npos);
  // Field-ids are what Iceberg maps by, so a rename is not a data loss.
  LB_CHECK(json.find(R"("field-id":1)") != std::string::npos);
}

LB_TEST(avro_round_trips_every_type_through_fastavro) {
  std::vector<AvroField> fields = {
      {.name = "b", .type = AvroType::boolean, .field_id = 1},
      {.name = "i", .type = AvroType::int32, .field_id = 2},
      {.name = "l", .type = AvroType::int64, .field_id = 3},
      {.name = "f", .type = AvroType::float32, .field_id = 4},
      {.name = "d", .type = AvroType::float64, .field_id = 5},
      {.name = "s", .type = AvroType::string, .field_id = 6},
      {.name = "by", .type = AvroType::bytes, .field_id = 7},
      // Nullable, so the union branch index is exercised in both directions.
      {.name = "opt", .type = AvroType::int64, .nullable = true, .field_id = 8},
      {.name = "opts", .type = AvroType::string, .nullable = true, .field_id = 9},
  };
  AvroWriter w("manifest_entry_test", fields);
  w.set_metadata("lb.test", "1");

  const auto add = [&](bool b, std::int32_t i, std::int64_t l, float f, double d,
                       const std::string& s, const std::string& by, bool opt_null,
                       std::int64_t opt, bool opts_null, const std::string& opts) {
    auto r = w.record();
    LB_CHECK(r.boolean_field(b).has_value());
    LB_CHECK(r.int32_field(i).has_value());
    LB_CHECK(r.int64_field(l).has_value());
    LB_CHECK(r.float32_field(f).has_value());
    LB_CHECK(r.float64_field(d).has_value());
    LB_CHECK(r.string_field(s).has_value());
    LB_CHECK(r.bytes_field(by).has_value());
    LB_CHECK((opt_null ? r.null_field() : r.int64_field(opt)).has_value());
    LB_CHECK((opts_null ? r.null_field() : r.string_field(opts)).has_value());
    const auto appended = w.append(r);
    if (!appended) std::printf("    append failed: %s\n", appended.error().message.c_str());
    LB_CHECK(appended.has_value());
  };

  // Explicit length: a const char* literal containing a NUL truncates there, so
  // "\x00\x01\xff" would arrive as the empty string — which fastavro duly reported as
  // b'' when this test was first written.
  add(true, 2147483647, 9223372036854775807LL, 1.5F, 2.25, "hello",
      std::string("\x00\x01\xff", 3), false, -1, true, "");
  // NULL and the empty string in the same nullable column, adjacent: the one pair a union
  // encoder must never conflate.
  add(false, -2147483648, -9223372036854775807LL - 1, -0.5F, -1e300, "ünïcodé",
      std::string("\x00", 1), true, 0, false, "");
  add(true, 0, 0, 0.0F, 0.0, "", "", false, 64, false, "not empty");

  const auto path = write_file("lb_avro_types.avro", w.finish());
  const auto out = run_python(
      "import fastavro;"
      "rs = list(fastavro.reader(open('" + path + "','rb')));"
      "assert len(rs) == 3, len(rs);"
      "assert rs[0]['b'] is True and rs[1]['b'] is False, [r['b'] for r in rs];"
      "assert rs[0]['i'] == 2147483647 and rs[1]['i'] == -2147483648, [r['i'] for r in rs];"
      "assert rs[0]['l'] == 9223372036854775807, rs[0]['l'];"
      "assert rs[1]['l'] == -9223372036854775808, rs[1]['l'];"
      "assert rs[0]['f'] == 1.5 and rs[1]['f'] == -0.5, [r['f'] for r in rs];"
      "assert rs[0]['d'] == 2.25 and rs[1]['d'] == -1e300, [r['d'] for r in rs];"
      "assert rs[0]['s'] == 'hello' and rs[1]['s'] == 'ünïcodé', [r['s'] for r in rs];"
      "assert rs[2]['s'] == '', repr(rs[2]['s']);"
      "assert rs[0]['by'] == b'\\\\x00\\\\x01\\\\xff', rs[0]['by'];"
      "assert rs[1]['by'] == b'\\\\x00', rs[1]['by'];"
      // The union: present, null, present — and an empty string that is NOT null.
      "assert rs[0]['opt'] == -1, rs[0]['opt'];"
      "assert rs[1]['opt'] is None, rs[1]['opt'];"
      "assert rs[2]['opt'] == 64, rs[2]['opt'];"
      "assert rs[0]['opts'] is None, rs[0]['opts'];"
      "assert rs[1]['opts'] == '', repr(rs[1]['opts']);"
      "assert rs[2]['opts'] == 'not empty', rs[2]['opts'];"
      "print('avro-ok')");
  if (out == "SKIP") {
    std::printf("    SKIP fastavro verification (venv not present)\n");
    return;
  }
  if (out.find("avro-ok") == std::string::npos) std::printf("    fastavro said: %s\n", out.c_str());
  LB_CHECK(out.find("avro-ok") != std::string::npos);
}

LB_TEST(avro_writes_a_nested_value_through_the_encoded_escape_hatch) {
  // Iceberg's manifests carry arrays and maps. Rather than teach this writer their structure,
  // the caller encodes them and passes the bytes through — so the nesting lives in the layer
  // that understands Iceberg, and fastavro is what confirms the bytes are right.
  std::vector<AvroField> fields = {
      {.name = "id", .type = AvroType::int64, .field_id = 1},
      {.name = "parts",
       .type = AvroType::encoded,
       .nullable = false,
       .schema_json = R"({"type":"array","items":"long"})",
       .field_id = 2},
  };
  AvroWriter w("with_array", fields);
  {
    // An Avro array is a count, the items, then a 0 terminator.
    std::string arr = lb::format::avro_zigzag(3);
    arr += lb::format::avro_zigzag(10);
    arr += lb::format::avro_zigzag(-20);
    arr += lb::format::avro_zigzag(300);
    arr += lb::format::avro_zigzag(0);
    auto r = w.record();
    LB_CHECK(r.int64_field(7).has_value());
    LB_CHECK(r.encoded_field(arr).has_value());
    LB_CHECK(w.append(r).has_value());
  }
  {
    // An empty array is just the terminator.
    auto r = w.record();
    LB_CHECK(r.int64_field(8).has_value());
    LB_CHECK(r.encoded_field(lb::format::avro_zigzag(0)).has_value());
    LB_CHECK(w.append(r).has_value());
  }
  const auto path = write_file("lb_avro_nested.avro", w.finish());
  const auto out = run_python(
      "import fastavro;"
      "rs = list(fastavro.reader(open('" + path + "','rb')));"
      "assert len(rs) == 2, len(rs);"
      "assert rs[0]['id'] == 7 and rs[0]['parts'] == [10,-20,300], rs[0];"
      "assert rs[1]['parts'] == [], rs[1];"
      "print('avro-ok')");
  if (out == "SKIP") {
    std::printf("    SKIP fastavro verification (venv not present)\n");
    return;
  }
  if (out.find("avro-ok") == std::string::npos) std::printf("    fastavro said: %s\n", out.c_str());
  LB_CHECK(out.find("avro-ok") != std::string::npos);
}

LB_TEST(avro_empty_file_is_still_readable) {
  // An Iceberg snapshot that adds no data files produces an empty manifest, and a header-only
  // file with no data block is the shape readers handle. A zero-record block is also legal but
  // some readers treat it as truncation.
  std::vector<AvroField> fields = {{.name = "x", .type = AvroType::int64, .field_id = 1}};
  AvroWriter w("empty", fields);
  const auto path = write_file("lb_avro_empty.avro", w.finish());
  const auto out = run_python(
      "import fastavro;"
      "rs = list(fastavro.reader(open('" + path + "','rb')));"
      "assert rs == [], rs;"
      "print('avro-ok')");
  if (out == "SKIP") {
    std::printf("    SKIP fastavro verification (venv not present)\n");
    return;
  }
  if (out.find("avro-ok") == std::string::npos) std::printf("    fastavro said: %s\n", out.c_str());
  LB_CHECK(out.find("avro-ok") != std::string::npos);
}

LB_TEST(avro_refuses_a_record_that_does_not_match_its_schema) {
  // The failure this guards is not a corrupt file — it is a file that decodes into values
  // shifted by one field, which reads as real data. So every mismatch is refused.
  std::vector<AvroField> fields = {
      {.name = "a", .type = AvroType::int64, .field_id = 1},
      {.name = "b", .type = AvroType::string, .field_id = 2},
  };
  AvroWriter w("strict", fields);

  // Too few fields.
  {
    auto r = w.record();
    LB_CHECK(r.int64_field(1).has_value());
    LB_CHECK(!w.append(r).has_value());
  }
  // Wrong type in position 2.
  {
    auto r = w.record();
    LB_CHECK(r.int64_field(1).has_value());
    const auto wrong = r.int64_field(2);
    LB_CHECK(!wrong.has_value());
    if (!wrong) LB_CHECK(wrong.error().message.find("'b'") != std::string::npos);
  }
  // Too many fields.
  {
    auto r = w.record();
    LB_CHECK(r.int64_field(1).has_value());
    LB_CHECK(r.string_field("x").has_value());
    LB_CHECK(!r.int64_field(3).has_value());
  }
  // NULL into a non-nullable field: there is no null branch to select.
  {
    auto r = w.record();
    const auto bad = r.null_field();
    LB_CHECK(!bad.has_value());
    if (!bad) LB_CHECK(bad.error().message.find("not nullable") != std::string::npos);
  }
}

LB_TEST(avro_reader_refuses_a_schema_whose_fields_do_not_line_up) {
  // Avro carries no field names on the wire: a record is decoded by position alone. So the
  // schema check is the ONLY thing standing between a file whose fields moved and a decode that
  // returns shifted values as if they were real data.
  //
  // This test exists because the check used to ask only whether each expected name appeared
  // ANYWHERE in the schema. Every manifest Spark writes declares the optional statistics fields
  // that ours omits, so such a file passed that check and then decoded `record_count` out of
  // `column_sizes` — a plausible number.
  using lb::format::AvroField;
  using lb::format::AvroType;

  const std::vector<AvroField> three = {
      {.name = "a", .type = AvroType::int64, .nullable = false},
      {.name = "b", .type = AvroType::string, .nullable = false},
      {.name = "c", .type = AvroType::int64, .nullable = false},
  };
  lb::format::AvroWriter w("r", three);
  {
    auto r = w.record();
    LB_CHECK(r.int64_field(7).has_value());
    LB_CHECK(r.string_field("hello").has_value());
    LB_CHECK(r.int64_field(9).has_value());
    LB_CHECK(w.append(r).has_value());
  }
  const auto file = w.finish();

  // The honest read still works.
  {
    auto got = lb::format::AvroReader::read(file, three);
    LB_CHECK(got.has_value());
    if (got && got->size() == 1) {
      LB_CHECK((*got)[0][0] == "7");
      LB_CHECK((*got)[0][1] == "hello");
      LB_CHECK((*got)[0][2] == "9");
    }
  }
  // A caller expecting FEWER fields than the file has. Every name it wants is present, so the
  // old check passed — and the values it returned were right only by luck of being a prefix.
  {
    const std::vector<AvroField> two = {three[0], three[1]};
    auto got = lb::format::AvroReader::read(file, two);
    LB_CHECK(!got.has_value());
    if (!got) LB_CHECK(got.error().message.find("shifted") != std::string::npos);
  }
  // Reordered: same names, same count, different positions. Decoding this would swap two values
  // of the same type silently.
  {
    const std::vector<AvroField> swapped = {three[0], three[2], three[1]};
    LB_CHECK(!lb::format::AvroReader::read(file, swapped).has_value());
  }
  // A caller expecting MORE fields than the file has.
  {
    auto more = three;
    more.push_back({.name = "d", .type = AvroType::int64, .nullable = false});
    LB_CHECK(!lb::format::AvroReader::read(file, more).has_value());
  }
}

LB_TEST(avro_field_names_are_read_at_the_top_level_only) {
  // The manifest_entry schema nests: its `data_file` field is a record with its own "name" and
  // "fields" keys. A field-name scan that ignored nesting would return the inner names too and
  // reject a manifest that is perfectly correct — so this pins the nesting case through the
  // reader, using a record that carries an encoded nested value.
  using lb::format::AvroField;
  using lb::format::AvroType;
  const std::vector<AvroField> fields = {
      {.name = "status", .type = AvroType::int32, .nullable = false, .field_id = 0},
      {.name = "nested",
       .type = AvroType::encoded,
       .nullable = false,
       .schema_json =
           R"({"type":"record","name":"inner","fields":[{"name":"decoy","type":"long"}]})",
       .field_id = 1},
  };
  lb::format::AvroWriter w("outer", fields);
  {
    auto r = w.record();
    LB_CHECK(r.int32_field(1).has_value());
    LB_CHECK(r.encoded_field(lb::format::avro_zigzag(42)).has_value());
    LB_CHECK(w.append(r).has_value());
  }
  const auto file = w.finish();
  // The nested value itself is still refused by the generic reader — that refusal is deliberate
  // and unchanged. What matters here is WHICH error comes back: the nested-type one, meaning the
  // schema check accepted the file, and not the shifted-fields one.
  auto got = lb::format::AvroReader::read(file, fields);
  LB_CHECK(!got.has_value());
  if (!got) {
    LB_CHECK(got.error().message.find("nested") != std::string::npos);
    LB_CHECK(got.error().message.find("shifted") == std::string::npos);
  }
}

LB_TEST(avro_reader_refuses_a_block_count_it_cannot_negate) {
  // A block count is signed and the negative form means |count| entries. `-count` is undefined
  // behaviour for INT64_MIN, and a zigzag varint of ten 0xFF-ish bytes decodes to exactly that:
  // UBSan caught it in CI as "negation of -9223372036854775808 cannot be represented".
  //
  // The value has to be built here rather than described, because it is the boundary that makes
  // the bug reachable — a merely large count negates fine and proves nothing. Ten bytes: nine
  // with the continuation bit set and seven value bits each (63 bits), then a final 0x01 that
  // supplies bit 63, so the accumulator is all ones and the un-zigzag is INT64_MIN.
  std::string file = "Obj\x01";
  for (int i = 0; i < 9; ++i) file.push_back('\xFF');
  file.push_back('\x01');

  // Cross-check the premise before trusting the assertion: if this varint did not really decode
  // to INT64_MIN the test would pass while exercising nothing, which is the vacuous-test trap.
  std::size_t at = 4;
  const auto decoded = lb::format::avro_read_zigzag(file, at);
  LB_REQUIRE(decoded.has_value());
  LB_CHECK(*decoded == std::numeric_limits<std::int64_t>::min());

  const std::vector<AvroField> fields = {{.name = "x", .type = AvroType::int64, .field_id = 1}};

  // With nothing after the count, the negative form's block length is what is missing, and that
  // is what the error must say.
  const auto truncated = lb::format::AvroReader::read(file, fields);
  LB_REQUIRE(!truncated.has_value());
  LB_CHECK(truncated.error().message.find("truncated Avro metadata block length") !=
           std::string::npos);

  // Given that byte, the negation completes — 2^63, well defined through the unsigned type — and
  // the count is then refused for exceeding the file rather than driving the loop.
  file.push_back('\x02');
  const auto bounded = lb::format::AvroReader::read(file, fields);
  LB_REQUIRE(!bounded.has_value());
  LB_CHECK(bounded.error().message.find("more than the bytes remaining") != std::string::npos);
}

LB_TEST(avro_writer_refuses_the_reader_only_types) {
  // `int_array` and `empty_record` exist so a manifest's nested `data_file` can be READ. They
  // have no schema name, so writing one would emit `"type":""` — a file no reader accepts, found
  // only when something tried to read it.
  using lb::format::AvroField;
  using lb::format::AvroType;
  for (const auto type : {AvroType::int_array, AvroType::empty_record}) {
    lb::format::AvroWriter w("r", {{.name = "a", .type = type, .nullable = false}});
    auto r = w.record();
    // The record cannot even be populated: there is no setter for these types, so the field
    // count check would fire too. The explicit refusal is what names the cause.
    const auto appended = w.append(r);
    LB_CHECK(!appended.has_value());
    if (!appended) {
      LB_CHECK(appended.error().message.find("reader-only") != std::string::npos);
    }
  }
}
