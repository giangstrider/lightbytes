#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

namespace lb::format {

// Minimal RFC 8259 JSON, hand-rolled.
//
// Every JSON this project touches is control plane: a progress object, an OAuth
// token response, a warehouse job status. Throughput is irrelevant, so the
// argument for a vectorised parser does not apply here — and the project already
// hand-rolls Parquet, Thrift, SigV4 and JWT rather than take a dependency it
// cannot verify. (simdjson remains the right answer for jsonb *payload* cells,
// which is a different problem: bulk, hot, and not this.)
//
// Numbers are kept as their source text and never converted to double, because
// the numbers that matter here are 64-bit positions. Parsing `937028968` into a
// double and back is lossless today and silently is not at 2^53.

class Value;
using Object = std::map<std::string, Value>;
using Array = std::vector<Value>;

class Value {
 public:
  enum class Kind : std::uint8_t { null, boolean, number, string, array, object };

  Value() = default;  // null
  explicit Value(bool b) : kind_(Kind::boolean), bool_(b) {}
  static Value number(std::string text);
  static Value string(std::string text);
  static Value array(Array items);
  static Value object(Object members);

  Kind kind() const { return kind_; }
  bool is_null() const { return kind_ == Kind::null; }

  // Typed accessors. Each returns nullopt/nullptr on a kind mismatch rather than
  // coercing: a field that is the wrong type in a response is a real signal, and
  // silently reading `"7"` as 7 hides an API change.
  std::optional<bool> as_bool() const;
  std::optional<std::string_view> as_number_text() const;
  std::optional<std::uint64_t> as_u64() const;
  std::optional<std::string_view> as_string() const;
  const Array* as_array() const;
  const Object* as_object() const;

  // Member of an object, or nullptr. Never throws, never inserts.
  const Value* find(std::string_view key) const;
  // Dotted path into nested objects: at("result.data.0") indexes arrays too.
  const Value* at(std::string_view path) const;

 private:
  Kind kind_ = Kind::null;
  bool bool_ = false;
  std::string text_;  // number text or string value
  std::shared_ptr<Array> array_;
  std::shared_ptr<Object> object_;
};

// Parses one JSON document. Trailing content other than whitespace is an error,
// because a truncated or doubled response should not parse as its first half.
std::expected<Value, Error> parse(std::string_view text);

// Escapes a string for embedding in a JSON document (without the quotes).
std::string escape(std::string_view s);

}  // namespace lb::format
