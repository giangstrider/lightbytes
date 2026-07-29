#include "lb/recon/canonical_local.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <openssl/evp.h>

namespace lb::recon {
namespace {

using K = LogicalKind;

Error no_rendering(const ColumnInfo& col, std::string_view why) {
  return Error{ErrorClass::recon_incomparable,
               "column '" + col.name + "': " + std::string(why)};
}

std::string lower(std::string s) {
  for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

// Trailing zeros then a trailing point, and only when a point is present — the
// same rule and the same reason as the SQL side, where deciding it from the
// declared scale turned "100" into "1".
std::string trim_fraction(std::string s) {
  if (s.find('.') == std::string::npos) return s;
  while (!s.empty() && s.back() == '0') s.pop_back();
  if (!s.empty() && s.back() == '.') s.pop_back();
  return s;
}

// Strips leading zeros and a redundant sign so "007" and "7" render alike, and
// "-0" becomes "0". A CSV routinely carries the padded form.
std::string normalise_number(std::string s) {
  bool neg = false;
  if (!s.empty() && (s.front() == '-' || s.front() == '+')) {
    neg = s.front() == '-';
    s.erase(0, 1);
  }
  std::size_t i = 0;
  while (i + 1 < s.size() && s[i] == '0' && s[i + 1] != '.') ++i;
  s.erase(0, i);
  s = trim_fraction(std::move(s));
  if (s.empty()) s = "0";
  const bool zero = std::all_of(s.begin(), s.end(), [](char c) { return c == '0' || c == '.'; });
  return (neg && !zero) ? "-" + s : s;
}

// "2026-01-01 10:00:00+00" / "2026-01-01T10:00:00Z" -> "2026-01-01 10:00:00".
//
// Only a zero offset is accepted. Converting a real offset would mean date
// arithmetic here, in a second implementation, for a case a caller can remove
// entirely by exporting in UTC — and a wrong conversion is exactly the silent
// false positive §17.4 exists to avoid.
std::expected<std::string, Error> normalise_timestamp(const ColumnInfo& col, std::string s,
                                                      bool instant) {
  if (!s.empty() && s.size() > 10 && s[10] == 'T') s[10] = ' ';
  if (instant) {
    if (!s.empty() && (s.back() == 'Z' || s.back() == 'z')) {
      s.pop_back();
    } else {
      // An offset is +HH, +HH:MM or -HH:MM after the time; anything non-zero is
      // refused rather than guessed at.
      const auto pos = s.find_last_of("+-");
      if (pos != std::string::npos && pos > 10) {
        const std::string off = s.substr(pos);
        const bool zero = off.find_first_not_of("+-0:") == std::string::npos;
        if (!zero) {
          return std::unexpected(no_rendering(
              col, "the value '" + s + "' carries a non-UTC offset; export the file in UTC, "
                   "because converting it here would be a second implementation of a "
                   "conversion the source can do exactly"));
        }
        s.erase(pos);
      }
    }
  }
  while (!s.empty() && s.back() == ' ') s.pop_back();
  return trim_fraction(std::move(s));
}

}  // namespace

std::expected<std::optional<std::string>, Error> canonical_value(
    const ColumnInfo& col, const std::optional<std::string>& raw, const CanonicalOptions& opts) {
  if (!raw.has_value()) return std::nullopt;
  const std::string& v = *raw;

  switch (col.logical.kind) {
    case K::string:
      return v;
    case K::int16:
    case K::int32:
    case K::int64:
    case K::decimal:
      return normalise_number(v);
    case K::float32:
    case K::float64: {
      if (v == "NaN" || v == "nan") return std::string("nan");
      if (v == "Infinity" || v == "inf") return std::string("inf");
      if (v == "-Infinity" || v == "-inf") return std::string("-inf");
      char buf[64];
      std::snprintf(buf, sizeof(buf), "%.*f", opts.float_places, std::strtod(v.c_str(), nullptr));
      return normalise_number(buf);
    }
    case K::boolean: {
      const std::string l = lower(v);
      if (l == "1" || l == "t" || l == "true" || l == "yes" || l == "y") return std::string("1");
      if (l == "0" || l == "f" || l == "false" || l == "no" || l == "n") return std::string("0");
      return std::unexpected(no_rendering(col, "'" + v + "' is not a boolean"));
    }
    case K::uuid:
      return lower(v);
    case K::binary:
      // Hex, lowercase, with Postgres' `\x` prefix removed if the file kept it.
      return lower(v.rfind("\\x", 0) == 0 ? v.substr(2) : v);
    case K::date:
      return v.size() > 10 ? v.substr(0, 10) : v;
    case K::time:
      return trim_fraction(v);
    case K::timestamp:
      return normalise_timestamp(col, v, false);
    case K::timestamptz:
      return normalise_timestamp(col, v, true);
    case K::json:
      if (opts.json_as_text) return v;
      return std::unexpected(no_rendering(col, "JSON text is not canonical"));
    case K::interval:
    case K::source_native:
      return std::unexpected(no_rendering(
          col, "no portable rendering for " + col.native_type + " outside its own engine"));
  }
  return std::unexpected(no_rendering(col, "unclassified type"));
}

std::string concat_canonical_local(const std::vector<std::optional<std::string>>& values) {
  std::string out;
  for (const auto& v : values) {
    if (!v.has_value()) {
      out += "-1:";
    } else {
      out += std::to_string(v->size()) + ":" + *v;
    }
  }
  return out;
}

std::string md5_hex_local(std::string_view data) {
  unsigned char digest[EVP_MAX_MD_SIZE] = {};
  unsigned int len = 0;
  EVP_MD_CTX* ctx = EVP_MD_CTX_new();
  EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);
  EVP_DigestUpdate(ctx, data.data(), data.size());
  EVP_DigestFinal_ex(ctx, digest, &len);
  EVP_MD_CTX_free(ctx);

  static const char* kHex = "0123456789abcdef";
  std::string out;
  out.reserve(len * 2);
  for (unsigned int i = 0; i < len; ++i) {
    out.push_back(kHex[digest[i] >> 4]);
    out.push_back(kHex[digest[i] & 0x0F]);
  }
  return out;
}

}  // namespace lb::recon
