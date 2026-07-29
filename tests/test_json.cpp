// Hand-rolled JSON.
//
// The parser is checked two ways. Directly, for the behaviours this project
// depends on — exact 64-bit numbers, strict rejection, path lookup. And
// differentially against Python's `json`, so "valid" and "invalid" are not just
// whatever this implementation happens to do: agreeing with an independent
// parser on both accept and reject is the actual claim.

#include "lb/format/json.hpp"

#include <cstdio>
#include <cstdlib>
#include <optional>
#include <filesystem>
#include <string>
#include <vector>

#include "lb_test.hpp"

namespace {

using lb::format::Value;

const Value* parse_ok(const std::string& text, Value& into) {
  auto v = lb::format::parse(text);
  if (!v) return nullptr;
  into = std::move(*v);
  return &into;
}

// Runs both documents through Python's json and reports whether it accepted.
// Returns nullopt when the venv is absent.
std::optional<bool> python_accepts(const std::string& doc) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) return std::nullopt;
  // The document goes in via a file, so quoting cannot alter it.
  const auto path = std::filesystem::temp_directory_path() / "lb_json_probe.json";
  {
    std::FILE* f = std::fopen(path.c_str(), "wb");
    if (f == nullptr) return std::nullopt;
    std::fwrite(doc.data(), 1, doc.size(), f);
    std::fclose(f);
  }
  // Exits 0 when Python accepts the document, non-zero when it rejects.
  const std::string probe = std::string(python) +
                            " -c \"import json;json.loads(open(r'" + path.string() +
                            "','rb').read().decode('utf-8'))\" 2>/dev/null";
  const int rc = std::system(probe.c_str());
  return rc == 0;
}

}  // namespace

LB_TEST(json_parses_the_shapes_a_progress_object_uses) {
  Value v;
  const auto* root = parse_ok(
      R"({"format_version":1,"pipeline_id":"orders_prod",
          "last_applied_commit_lsn":"937028968","done":true,"note":null})",
      v);
  LB_CHECK(root != nullptr);
  if (root == nullptr) return;
  LB_CHECK(root->kind() == Value::Kind::object);
  const auto* id = root->find("pipeline_id");
  LB_CHECK(id != nullptr);
  if (id) LB_CHECK(*id->as_string() == "orders_prod");
  const auto* done = root->find("done");
  LB_CHECK(done != nullptr && done->as_bool().value_or(false));
  const auto* note = root->find("note");
  LB_CHECK(note != nullptr && note->is_null());
  LB_CHECK(root->find("absent") == nullptr);
}

LB_TEST(json_keeps_64_bit_positions_exact) {
  // The reason numbers are kept as text: a WAL position past 2^53 must survive a
  // round trip, and a double cannot promise that.
  Value v;
  const auto* root = parse_ok(R"({"a":9007199254740993,"b":"9007199254740993",
                                  "c":18446744073709551615})", v);
  LB_CHECK(root != nullptr);
  if (root == nullptr) return;
  LB_CHECK(root->find("a")->as_number_text() == "9007199254740993");
  LB_CHECK(root->find("a")->as_u64() == 9007199254740993ULL);
  // A number written as a string reads back the same, which is how positions are
  // published when the consumer's JSON number handling cannot be trusted.
  LB_CHECK(root->find("b")->as_u64() == 9007199254740993ULL);
  LB_CHECK(root->find("c")->as_u64() == 18446744073709551615ULL);
}

LB_TEST(json_typed_accessors_do_not_coerce) {
  Value v;
  const auto* root = parse_ok(R"({"n":7,"s":"7","b":true})", v);
  LB_CHECK(root != nullptr);
  if (root == nullptr) return;
  // A field of the wrong type is a signal that the shape changed, so it reads as
  // absent rather than being quietly converted.
  LB_CHECK(!root->find("n")->as_string().has_value());
  LB_CHECK(!root->find("s")->as_number_text().has_value());
  LB_CHECK(!root->find("b")->as_u64().has_value());
  LB_CHECK(root->find("n")->as_array() == nullptr);
  LB_CHECK(root->find("n")->as_object() == nullptr);
}

LB_TEST(json_path_lookup_walks_objects_and_arrays) {
  // The shape warehouse APIs return results in.
  Value v;
  const auto* root = parse_ok(R"({"result":{"data_array":[["0/16B374A8","41"],["x","y"]]}})", v);
  LB_CHECK(root != nullptr);
  if (root == nullptr) return;
  const auto* cell = root->at("result.data_array.0.0");
  LB_CHECK(cell != nullptr);
  if (cell) LB_CHECK(*cell->as_string() == "0/16B374A8");
  LB_CHECK(*root->at("result.data_array.0.1")->as_string() == "41");
  LB_CHECK(root->at("result.data_array.9.0") == nullptr);   // out of range
  LB_CHECK(root->at("result.missing.0") == nullptr);
}

LB_TEST(json_decodes_escapes_including_surrogate_pairs) {
  Value v;
  const auto* root = parse_ok(R"({"s":"a\"b\\c\nd\te\u0041\u00e9\ud83d\ude00"})", v);
  LB_CHECK(root != nullptr);
  if (root == nullptr) return;
  const auto s = *root->find("s")->as_string();
  LB_CHECK(s.find("a\"b\\c\nd\te") == 0);
  LB_CHECK(s.find("A") != std::string_view::npos);
  LB_CHECK(s.find("\xc3\xa9") != std::string_view::npos);          // é
  LB_CHECK(s.find("\xf0\x9f\x98\x80") != std::string_view::npos);  // U+1F600
}

LB_TEST(json_rejects_what_it_should_reject) {
  // Being stricter than necessary is fine; being laxer means accepting a
  // truncated response as a whole one.
  for (const char* bad : {
           "",            "{",         "}",        "[1,",       "[1,]",
           "{\"a\":}",    "{\"a\" 1}", "{a:1}",    "{'a':1}",   "01",
           "1.",          ".5",        "1e",       "+1",        "nul",
           "tru",         "\"unterminated",        "{\"a\":1} extra",
           "[1] [2]",     "\"\\q\"",   "\"\\u00\"",             "\"\\ud83d\"",
       }) {
    const auto v = lb::format::parse(bad);
    if (v.has_value()) std::printf("    accepted but should not: %s\n", bad);
    LB_CHECK(!v.has_value());
  }
}

LB_TEST(json_rejects_nesting_deeper_than_the_cap) {
  std::string deep(200, '[');
  deep += std::string(200, ']');
  LB_CHECK(!lb::format::parse(deep).has_value());
  // Well within the cap still parses, so the guard is not simply "deep is bad".
  std::string fine(20, '[');
  fine += "1";
  fine += std::string(20, ']');
  LB_CHECK(lb::format::parse(fine).has_value());
}

LB_TEST(json_escape_round_trips_through_our_own_parser) {
  const std::string raw = "quote\" back\\slash\nnew\ttab\x01ctrl";
  const auto doc = "{\"v\":\"" + lb::format::escape(raw) + "\"}";
  auto v = lb::format::parse(doc);
  LB_CHECK(v.has_value());
  if (v) {
    const auto* got = v->find("v");
    LB_CHECK(got != nullptr);
    if (got) LB_CHECK(*got->as_string() == raw);
  }
}

LB_TEST(json_agrees_with_python_on_accept_and_reject) {
  const std::vector<std::string> docs = {
      R"({"a":1,"b":[1,2,3],"c":{"d":null},"e":true,"f":-1.5e10})",
      R"([])",
      R"({})",
      R"("just a string")",
      R"(42)",
      R"({"unicode":"\u00e9\ud83d\ude00","esc":"a\/b"})",
      // Invalid, and both should say so.
      R"({"a":01})",
      R"({"a":})",
      R"([1,])",
      R"({"a":1,})",
      R"(tru)",
      R"({"a":1} trailing)",
  };
  bool ran_any = false;
  for (const auto& doc : docs) {
    const auto py = python_accepts(doc);
    if (!py) {
      std::printf("    SKIP python json cross-check (venv absent)\n");
      return;
    }
    ran_any = true;
    const bool ours = lb::format::parse(doc).has_value();
    if (ours != *py) {
      std::printf("    disagreement on %s: ours=%d python=%d\n", doc.c_str(),
                  static_cast<int>(ours), static_cast<int>(*py));
    }
    LB_CHECK(ours == *py);
  }
  LB_CHECK(ran_any);
}

LB_TEST(json_survives_mutated_and_random_input) {
  // A deterministic stand-in for the fuzzer, so the parser is exercised against
  // hostile bytes even in builds where libFuzzer is unavailable — and, more
  // usefully, under the ASan job, where an over-read becomes a failure rather
  // than a silent read of somebody else's memory.
  //
  // A fixed LCG rather than a real PRNG: a failure here must be reproducible.
  std::uint64_t seed = 0x9E3779B97F4A7C15ULL;
  const auto next = [&seed]() -> std::uint8_t {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<std::uint8_t>(seed >> 33);
  };

  const std::string valid =
      R"({"a":1,"b":[1,2,{"c":"x"}],"d":null,"e":true,"f":"é","g":-1.5e3})";

  // Random bytes: almost all rejected, and none may crash.
  for (int i = 0; i < 4000; ++i) {
    std::string buf;
    const int len = next() % 64;
    for (int j = 0; j < len; ++j) buf.push_back(static_cast<char>(next()));
    (void)lb::format::parse(buf);
  }

  // Truncations of a valid document: every prefix must be rejected cleanly
  // rather than parsed as if it were whole.
  for (std::size_t cut = 0; cut < valid.size(); ++cut) {
    const auto v = lb::format::parse(valid.substr(0, cut));
    if (v.has_value()) {
      // A prefix may legitimately parse only when it is itself a whole document,
      // which this fixture's prefixes never are.
      std::printf("    prefix of length %zu parsed unexpectedly\n", cut);
      LB_CHECK(false);
    }
  }

  // Single-byte mutations of a valid document: accepted or rejected, never fatal.
  for (std::size_t pos = 0; pos < valid.size(); ++pos) {
    for (int k = 0; k < 4; ++k) {
      std::string m = valid;
      m[pos] = static_cast<char>(next());
      (void)lb::format::parse(m);
    }
  }
  LB_CHECK(true);  // reaching here without a crash or a sanitizer report is the assertion
}
