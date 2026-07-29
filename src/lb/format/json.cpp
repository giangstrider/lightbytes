#include "lb/format/json.hpp"

#include <charconv>
#include <cstdio>
#include <utility>

namespace lb::format {
namespace {

// Bounds a pathological document from becoming a stack overflow. Nothing this
// project reads nests anywhere near this.
constexpr int kMaxDepth = 64;

class Parser {
 public:
  explicit Parser(std::string_view text) : t_(text) {}

  std::expected<Value, Error> run() {
    skip_ws();
    auto v = parse_value(0);
    if (!v) return v;
    skip_ws();
    if (pos_ != t_.size()) return fail("trailing content after the document");
    return v;
  }

 private:
  std::unexpected<Error> fail(const char* what) const {
    return std::unexpected(Error{ErrorClass::data_quality,
                                 "malformed JSON at offset " + std::to_string(pos_) + ": " + what});
  }

  bool eof() const { return pos_ >= t_.size(); }
  char peek() const { return t_[pos_]; }

  void skip_ws() {
    while (!eof()) {
      const char c = t_[pos_];
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
        ++pos_;
      } else {
        break;
      }
    }
  }

  bool literal(std::string_view word) {
    if (t_.compare(pos_, word.size(), word) != 0) return false;
    pos_ += word.size();
    return true;
  }

  std::expected<Value, Error> parse_value(int depth) {
    if (depth > kMaxDepth) return fail("nesting too deep");
    if (eof()) return fail("unexpected end of input");
    switch (peek()) {
      case 'n':
        if (!literal("null")) return fail("expected null");
        return Value();
      case 't':
        if (!literal("true")) return fail("expected true");
        return Value(true);
      case 'f':
        if (!literal("false")) return fail("expected false");
        return Value(false);
      case '"': return parse_string();
      case '[': return parse_array(depth);
      case '{': return parse_object(depth);
      default: return parse_number();
    }
  }

  std::expected<Value, Error> parse_string() {
    auto s = scan_string();
    if (!s) return std::unexpected(s.error());
    return Value::string(std::move(*s));
  }

  // Returns the decoded string; escapes are resolved here so callers never see
  // them.
  std::expected<std::string, Error> scan_string() {
    if (eof() || peek() != '"') return fail("expected a string");
    ++pos_;
    std::string out;
    while (true) {
      if (eof()) return fail("unterminated string");
      const char c = t_[pos_++];
      if (c == '"') return out;
      if (c != '\\') {
        // Control characters must be escaped in JSON; accepting them raw would
        // let us round-trip a document a strict parser rejects.
        if (static_cast<unsigned char>(c) < 0x20) return fail("raw control character in string");
        out.push_back(c);
        continue;
      }
      if (eof()) return fail("unterminated escape");
      switch (const char e = t_[pos_++]) {
        case '"': out.push_back('"'); break;
        case '\\': out.push_back('\\'); break;
        case '/': out.push_back('/'); break;
        case 'b': out.push_back('\b'); break;
        case 'f': out.push_back('\f'); break;
        case 'n': out.push_back('\n'); break;
        case 'r': out.push_back('\r'); break;
        case 't': out.push_back('\t'); break;
        case 'u': {
          auto cp = scan_hex4();
          if (!cp) return std::unexpected(cp.error());
          std::uint32_t code = *cp;
          // Surrogate pair: the low half is a separate \u escape.
          if (code >= 0xD800 && code <= 0xDBFF) {
            if (t_.compare(pos_, 2, "\\u") != 0) return fail("unpaired high surrogate");
            pos_ += 2;
            auto lo = scan_hex4();
            if (!lo) return std::unexpected(lo.error());
            if (*lo < 0xDC00 || *lo > 0xDFFF) return fail("invalid low surrogate");
            code = 0x10000 + ((code - 0xD800) << 10) + (*lo - 0xDC00);
          } else if (code >= 0xDC00 && code <= 0xDFFF) {
            return fail("unexpected low surrogate");
          }
          append_utf8(out, code);
          break;
        }
        default: (void)e; return fail("unknown escape");
      }
    }
  }

  std::expected<std::uint32_t, Error> scan_hex4() {
    if (pos_ + 4 > t_.size()) return fail("truncated \\u escape");
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
      const char c = t_[pos_++];
      v <<= 4;
      if (c >= '0' && c <= '9') {
        v |= static_cast<std::uint32_t>(c - '0');
      } else if (c >= 'a' && c <= 'f') {
        v |= static_cast<std::uint32_t>(c - 'a' + 10);
      } else if (c >= 'A' && c <= 'F') {
        v |= static_cast<std::uint32_t>(c - 'A' + 10);
      } else {
        return fail("non-hex digit in \\u escape");
      }
    }
    return v;
  }

  static void append_utf8(std::string& out, std::uint32_t cp) {
    if (cp < 0x80) {
      out.push_back(static_cast<char>(cp));
    } else if (cp < 0x800) {
      out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
      out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else if (cp < 0x10000) {
      out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
      out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
      out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else {
      out.push_back(static_cast<char>(0xF0 | (cp >> 18)));
      out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
      out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
      out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    }
  }

  std::expected<Value, Error> parse_number() {
    const std::size_t start = pos_;
    if (!eof() && peek() == '-') ++pos_;
    // Integer part: either a lone 0, or 1-9 followed by digits. "01" is invalid
    // JSON, and accepting it would make us more permissive than the servers we
    // talk to.
    if (eof()) return fail("expected a number");
    if (peek() == '0') {
      ++pos_;
    } else if (peek() >= '1' && peek() <= '9') {
      while (!eof() && peek() >= '0' && peek() <= '9') ++pos_;
    } else {
      return fail("expected a number");
    }
    if (!eof() && peek() == '.') {
      ++pos_;
      if (eof() || peek() < '0' || peek() > '9') return fail("expected a digit after '.'");
      while (!eof() && peek() >= '0' && peek() <= '9') ++pos_;
    }
    if (!eof() && (peek() == 'e' || peek() == 'E')) {
      ++pos_;
      if (!eof() && (peek() == '+' || peek() == '-')) ++pos_;
      if (eof() || peek() < '0' || peek() > '9') return fail("expected a digit in the exponent");
      while (!eof() && peek() >= '0' && peek() <= '9') ++pos_;
    }
    return Value::number(std::string(t_.substr(start, pos_ - start)));
  }

  std::expected<Value, Error> parse_array(int depth) {
    ++pos_;  // '['
    Array items;
    skip_ws();
    if (!eof() && peek() == ']') {
      ++pos_;
      return Value::array(std::move(items));
    }
    while (true) {
      skip_ws();
      auto v = parse_value(depth + 1);
      if (!v) return v;
      items.push_back(std::move(*v));
      skip_ws();
      if (eof()) return fail("unterminated array");
      if (peek() == ',') {
        ++pos_;
        continue;
      }
      if (peek() == ']') {
        ++pos_;
        return Value::array(std::move(items));
      }
      return fail("expected ',' or ']'");
    }
  }

  std::expected<Value, Error> parse_object(int depth) {
    ++pos_;  // '{'
    Object members;
    skip_ws();
    if (!eof() && peek() == '}') {
      ++pos_;
      return Value::object(std::move(members));
    }
    while (true) {
      skip_ws();
      auto key = scan_string();
      if (!key) return std::unexpected(key.error());
      skip_ws();
      if (eof() || peek() != ':') return fail("expected ':'");
      ++pos_;
      skip_ws();
      auto v = parse_value(depth + 1);
      if (!v) return v;
      members.insert_or_assign(std::move(*key), std::move(*v));
      skip_ws();
      if (eof()) return fail("unterminated object");
      if (peek() == ',') {
        ++pos_;
        continue;
      }
      if (peek() == '}') {
        ++pos_;
        return Value::object(std::move(members));
      }
      return fail("expected ',' or '}'");
    }
  }

  std::string_view t_;
  std::size_t pos_ = 0;
};

}  // namespace

Value Value::number(std::string text) {
  Value v;
  v.kind_ = Kind::number;
  v.text_ = std::move(text);
  return v;
}

Value Value::string(std::string text) {
  Value v;
  v.kind_ = Kind::string;
  v.text_ = std::move(text);
  return v;
}

Value Value::array(Array items) {
  Value v;
  v.kind_ = Kind::array;
  v.array_ = std::make_shared<Array>(std::move(items));
  return v;
}

Value Value::object(Object members) {
  Value v;
  v.kind_ = Kind::object;
  v.object_ = std::make_shared<Object>(std::move(members));
  return v;
}

std::optional<bool> Value::as_bool() const {
  if (kind_ != Kind::boolean) return std::nullopt;
  return bool_;
}

std::optional<std::string_view> Value::as_number_text() const {
  if (kind_ != Kind::number) return std::nullopt;
  return std::string_view(text_);
}

std::optional<std::uint64_t> Value::as_u64() const {
  // Accepts a number, and also a number carried as a string — which is how a
  // 64-bit position is written when the producer cannot trust the consumer's
  // JSON number handling. Both are exact; neither goes through a double.
  std::string_view text;
  if (kind_ == Kind::number || kind_ == Kind::string) {
    text = text_;
  } else {
    return std::nullopt;
  }
  std::uint64_t out = 0;
  const auto* first = text.data();
  const auto res = std::from_chars(first, first + text.size(), out);
  if (res.ec != std::errc{} || res.ptr != first + text.size()) return std::nullopt;
  return out;
}

std::optional<std::string_view> Value::as_string() const {
  if (kind_ != Kind::string) return std::nullopt;
  return std::string_view(text_);
}

const Array* Value::as_array() const {
  return kind_ == Kind::array ? array_.get() : nullptr;
}

const Object* Value::as_object() const {
  return kind_ == Kind::object ? object_.get() : nullptr;
}

const Value* Value::find(std::string_view key) const {
  const auto* obj = as_object();
  if (obj == nullptr) return nullptr;
  const auto it = obj->find(std::string(key));
  return it == obj->end() ? nullptr : &it->second;
}

const Value* Value::at(std::string_view path) const {
  const Value* cur = this;
  while (!path.empty() && cur != nullptr) {
    const auto dot = path.find('.');
    const auto head = path.substr(0, dot);
    path = dot == std::string_view::npos ? std::string_view{} : path.substr(dot + 1);
    if (const auto* arr = cur->as_array()) {
      std::size_t idx = 0;
      const auto* first = head.data();
      const auto res = std::from_chars(first, first + head.size(), idx);
      if (res.ec != std::errc{} || res.ptr != first + head.size() || idx >= arr->size()) {
        return nullptr;
      }
      cur = &(*arr)[idx];
      continue;
    }
    cur = cur->find(head);
  }
  return cur;
}

std::expected<Value, Error> parse(std::string_view text) { return Parser(text).run(); }

std::string escape(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 16);
  for (const char c : s) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", c);
          out += buf;
        } else {
          out.push_back(c);
        }
    }
  }
  return out;
}

}  // namespace lb::format
