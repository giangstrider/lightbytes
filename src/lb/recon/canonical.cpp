#include "lb/recon/canonical.hpp"

#include "lb/recon/compat.hpp"

namespace lb::recon {
namespace {

using K = LogicalKind;

Error not_comparable(const ColumnInfo& col, std::string_view why) {
  return Error{ErrorClass::recon_incomparable,
               "column '" + col.name + "' (" + col.native_type + ") has no canonical text " +
                   "rendering: " + std::string(why)};
}

// Strips trailing zeros and then a trailing point — but ONLY when a point is
// actually present, tested on the string rather than inferred from the declared
// scale.
//
// The inferred version was wrong and the differential rig caught it: ClickHouse's
// `toString(Decimal(14,4))` does not pad to the declared scale, so a value
// declared with four decimal places arrives as "100", and trimming trailing
// zeros from that yields "1". The same reasoning would have turned "0" into the
// empty string. Deciding statically about a rendering three engines produce
// independently is exactly the assumption §17.4 exists to distrust, so the test
// happens where the string is.
std::string trim_fraction(EndpointKind engine, const std::string& e) {
  switch (engine) {
    case EndpointKind::postgres:
      return "CASE WHEN strpos(" + e + ", '.') > 0 THEN rtrim(rtrim(" + e + ", '0'), '.') ELSE " +
             e + " END";
    case EndpointKind::mysql:
      return "IF(LOCATE('.', " + e + ") > 0, TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM " + e +
             ")), " + e + ")";
    case EndpointKind::clickhouse:
      return "if(position(" + e + ", '.') > 0, trim(TRAILING '.' FROM trim(TRAILING '0' FROM " +
             e + ")), " + e + ")";
    default:
      return e;
  }
}

// --- Postgres ---------------------------------------------------------------

std::expected<std::string, Error> pg_expr(const ColumnInfo& col, const CanonicalOptions& opts) {
  const std::string x = quote_ident(EndpointKind::postgres, col.name);
  const int p = col.logical.precision;

  switch (col.logical.kind) {
    case K::boolean:
      return "CASE WHEN " + x + " THEN '1' ELSE '0' END";
    case K::int16:
    case K::int32:
    case K::int64:
      return x + "::text";
    case K::decimal:
      // trim_scale is PG13+, which is the supported floor. It does exactly the
      // canonical rule — 10.50 -> 10.5, 10.00 -> 10 — including for an
      // unconstrained numeric, where no static scale is available to reason from.
      return "trim_scale(" + x + ")::text";
    case K::float32:
    case K::float64: {
      // Rendered through numeric so the result is a fixed-scale decimal rather
      // than whatever shortest-round-trip form the engine prefers, then trimmed
      // like any other decimal. The non-finite cases are handled before the cast
      // because numeric could not hold Infinity before PG14 and would raise.
      const std::string rounded =
          "trim_scale(round(" + x + "::numeric, " + std::to_string(opts.float_places) + "))::text";
      return "CASE WHEN " + x + " = 'Infinity'::float8 THEN 'inf' " +
             "WHEN " + x + " = '-Infinity'::float8 THEN '-inf' " +
             // Only NaN is unequal to itself.
             "WHEN " + x + " <> " + x + " THEN 'nan' ELSE " + rounded + " END";
    }
    case K::string:
      // bpchar is blank-padded to its declared width in storage and the padding
      // is not semantically there; varchar and text keep every byte.
      return (opts.trim_char_padding && col.native_type.starts_with("character("))
                 ? "rtrim(" + x + ")"
                 : x + "::text";
    case K::binary:
      return "encode(" + x + ", 'hex')";
    case K::uuid:
      return "lower(" + x + "::text)";
    case K::date:
      return "to_char(" + x + ", 'YYYY-MM-DD')";
    case K::time:
      return trim_fraction(EndpointKind::postgres, "to_char(" + x + ", 'HH24:MI:SS.US')");
    case K::timestamp:
      return trim_fraction(EndpointKind::postgres,
                           "to_char(" + x + ", 'YYYY-MM-DD HH24:MI:SS.US')");
    case K::timestamptz:
      // An instant, so it is rendered at UTC and carries no offset suffix. Doing
      // this in the expression rather than by session TimeZone keeps the answer
      // independent of who is connected.
      return trim_fraction(
          EndpointKind::postgres,
          "to_char(" + x + " AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')");
    case K::json:
      // jsonb is stored canonically — keys sorted, whitespace normalised — so it
      // really does compare. Plain json preserves the input text and does not.
      if (col.native_type == "jsonb" || opts.json_as_text) return x + "::text";
      return std::unexpected(not_comparable(
          col, "json preserves the document's own text; jsonb is canonical and does compare, "
               "or set --json-mode text"));
    case K::interval:
      return x + "::text";
    case K::source_native:
      return x + "::text";
  }
  (void)p;
  return std::unexpected(not_comparable(col, "unclassified type"));
}

// --- MySQL ------------------------------------------------------------------

std::expected<std::string, Error> my_expr(const ColumnInfo& col, const CanonicalOptions& opts) {
  const std::string x = quote_ident(EndpointKind::mysql, col.name);

  switch (col.logical.kind) {
    case K::boolean:
      return "IF(" + x + ", '1', '0')";
    case K::int16:
    case K::int32:
    case K::int64:
      return "CAST(" + x + " AS CHAR)";
    case K::decimal: {
      return trim_fraction(EndpointKind::mysql, "CAST(" + x + " AS CHAR)");
    }
    case K::float32:
    case K::float64: {
      return trim_fraction(EndpointKind::mysql,
                           "CAST(CAST(" + x + " AS DECIMAL(65," +
                               std::to_string(opts.float_places) + ")) AS CHAR)");
    }
    case K::string:
      // MySQL strips CHAR padding on retrieval already; RTRIM makes that explicit
      // so the two engines are told the same thing rather than agreeing by luck.
      return (opts.trim_char_padding && col.native_type.starts_with("char("))
                 ? "RTRIM(" + x + ")"
                 : x;
    case K::binary:
      return "LOWER(HEX(" + x + "))";
    case K::uuid:
      return "LOWER(" + x + ")";
    case K::date:
      return "DATE_FORMAT(" + x + ", '%Y-%m-%d')";
    case K::timestamp:
    case K::timestamptz:
      // %f is always six digits, so a point is always present and the trim is
      // safe. TIMESTAMP is UTC-stored and rendered in the session zone, which
      // `session_setup` pins to +00:00.
      return trim_fraction(EndpointKind::mysql,
                           "DATE_FORMAT(" + x + ", '%Y-%m-%d %H:%i:%s.%f')");
    case K::time:
      return trim_fraction(EndpointKind::mysql, "DATE_FORMAT(" + x + ", '%H:%i:%s.%f')");
    case K::interval:
      // This is MySQL's TIME: a signed duration from -838:59:59 to 838:59:59,
      // not a time of day, and nothing in another family renders it the same way.
      return std::unexpected(not_comparable(
          col, "MySQL TIME is a signed duration and no other family renders it identically"));
    case K::json:
      if (opts.json_as_text) return "CAST(" + x + " AS CHAR)";
      return std::unexpected(
          not_comparable(col, "MySQL normalises JSON on storage but not to any other engine's "
                              "form; set --json-mode text to compare it raw"));
    case K::source_native:
      return "CAST(" + x + " AS CHAR)";
  }
  return std::unexpected(not_comparable(col, "unclassified type"));
}

// --- ClickHouse --------------------------------------------------------------

std::expected<std::string, Error> ch_expr(const ColumnInfo& col, const CanonicalOptions& opts) {
  const std::string x = quote_ident(EndpointKind::clickhouse, col.name);

  switch (col.logical.kind) {
    case K::boolean:
      return "if(" + x + ", '1', '0')";
    case K::int16:
    case K::int32:
    case K::int64:
      return "toString(" + x + ")";
    case K::decimal: {
      return trim_fraction(EndpointKind::clickhouse, "toString(" + x + ")");
    }
    case K::float32:
    case K::float64: {
      // Through Decimal128 for the same reason as the other two: a fixed scale
      // rather than the engine's preferred shortest form.
      return trim_fraction(
          EndpointKind::clickhouse,
          "toString(toDecimal128(" + x + ", " + std::to_string(opts.float_places) + "))");
    }
    case K::string:
      return x;
    case K::binary:
      return "lower(hex(" + x + "))";
    case K::uuid:
      return "lower(toString(" + x + "))";
    case K::date:
      return "toString(" + x + ")";
    case K::timestamp:
    case K::timestamptz:
      // DateTime has no sub-second part at all, so formatting it explicitly is
      // both correct and avoids a trim that would eat the seconds' own zeros —
      // "10:00:00" trimmed of trailing zeros is "10:0".
      if (col.logical.precision <= 0) {
        return "formatDateTime(toTimeZone(" + x + ", 'UTC'), '%Y-%m-%d %H:%M:%S')";
      }
      return trim_fraction(EndpointKind::clickhouse,
                           "toString(toTimeZone(" + x + ", 'UTC'))");
    case K::time:
    case K::interval:
      return std::unexpected(not_comparable(col, "ClickHouse has no interval type to render"));
    case K::json:
      if (opts.json_as_text) return "toString(" + x + ")";
      return std::unexpected(not_comparable(col, "JSON text is not canonical"));
    case K::source_native:
      return std::unexpected(not_comparable(
          col, "no portable rendering for " + col.native_type + " (Array, Map, Tuple, Enum "
               "and friends print in ClickHouse's own syntax)"));
  }
  return std::unexpected(not_comparable(col, "unclassified type"));
}

}  // namespace

std::string quote_ident(EndpointKind engine, std::string_view name) {
  const char q = engine == EndpointKind::postgres ? '"' : '`';
  std::string out(1, q);
  for (const char c : name) {
    if (c == q) out.push_back(q);
    out.push_back(c);
  }
  out.push_back(q);
  return out;
}

std::string quote_literal(EndpointKind engine, std::string_view value) {
  std::string out = "'";
  for (const char c : value) {
    // Postgres does not treat a backslash as an escape in a standard-conforming
    // string; MySQL and ClickHouse do, and doubling it there is required.
    if (c == '\'') {
      out.push_back('\'');
    } else if (c == '\\' && engine != EndpointKind::postgres) {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

std::expected<std::string, Error> canonical_expr(EndpointKind engine, const ColumnInfo& col,
                                                 const CanonicalOptions& opts) {
  switch (engine) {
    case EndpointKind::postgres: return pg_expr(col, opts);
    case EndpointKind::mysql: return my_expr(col, opts);
    case EndpointKind::clickhouse: return ch_expr(col, opts);
    default:
      return std::unexpected(Error{ErrorClass::config,
                                   "no canonical rendering for endpoint kind '" +
                                       std::string(to_string(engine)) + "' yet"});
  }
}

std::string concat_canonical(EndpointKind engine, const std::vector<std::string>& exprs) {
  if (exprs.empty()) return engine == EndpointKind::postgres ? "''::text" : "''";
  std::string out;
  for (const auto& e : exprs) {
    std::string piece;
    switch (engine) {
      case EndpointKind::postgres:
        // A NULL anywhere in a `||` chain makes the whole chain NULL, which is
        // exactly the signal wanted — coalesce turns it into the one token no
        // value can produce.
        piece = "coalesce(octet_length(" + e + ")::text || ':' || (" + e + "), '-1:')";
        break;
      case EndpointKind::mysql:
        piece = "COALESCE(CONCAT(LENGTH(" + e + "), ':', " + e + "), '-1:')";
        break;
      case EndpointKind::clickhouse:
        piece = "ifNull(concat(toString(length(" + e + ")), ':', " + e + "), '-1:')";
        break;
      default:
        piece = e;
    }
    if (out.empty()) {
      out = piece;
    } else if (engine == EndpointKind::postgres) {
      out += " || " + piece;
    } else {
      out = "CONCAT(" + out + ", " + piece + ")";
    }
  }
  return out;
}

std::string md5_hex(EndpointKind engine, const std::string& expr) {
  switch (engine) {
    case EndpointKind::postgres:
      return "md5(" + expr + ")";
    case EndpointKind::mysql:
      // CONVERT before hashing: MD5 hashes the bytes of whatever charset the
      // string is in, and a latin1 column would otherwise hash latin1 bytes
      // while Postgres hashed the UTF-8 ones. This is the same hazard the schema
      // pass warns about, closed here rather than merely reported.
      return "LOWER(MD5(CONVERT(" + expr + " USING utf8mb4)))";
    case EndpointKind::clickhouse:
      return "lower(hex(MD5(" + expr + ")))";
    default:
      return expr;
  }
}

std::string order_term(EndpointKind engine, const ColumnInfo& col) {
  const std::string x = quote_ident(engine, col.name);
  if (col.logical.kind != K::string) return x;
  switch (engine) {
    case EndpointKind::postgres:
      return x + " COLLATE \"C\"";
    case EndpointKind::mysql:
      // utf8mb4_bin orders by the utf8mb4 bytes, which are UTF-8 bytes — the
      // same order `COLLATE "C"` gives Postgres.
      return x + " COLLATE utf8mb4_bin";
    case EndpointKind::clickhouse:
      // Byte ordering is what a String column already has.
      return x;
    default:
      return x;
  }
}

std::vector<std::string> session_setup(EndpointKind engine) {
  switch (engine) {
    case EndpointKind::mysql:
      // Both are correctness, not hygiene. TIMESTAMP renders in the session zone,
      // and the handshake takes the connection charset from the *server's*
      // default rather than negotiating utf8mb4.
      return {"SET SESSION time_zone = '+00:00'", "SET NAMES utf8mb4"};
    case EndpointKind::postgres:
      // The canonical expressions name UTC explicitly, so nothing depends on the
      // session's TimeZone. Set anyway, so a `--explain` dump of raw values reads
      // the same as the digest that flagged it.
      return {"SET TIME ZONE 'UTC'"};
    case EndpointKind::duckdb:
    case EndpointKind::parquet:
      // Not hygiene either. DuckDB renders TIMESTAMP WITH TIME ZONE in the
      // machine's local zone, so a Parquet file read on a +07 laptop produced
      // '2026-01-01 07:00:01+07' for an instant Postgres called
      // '2026-01-01 00:00:01'. The canonicaliser refused it rather than
      // converting — which is what surfaced this — and pinning the session is
      // the actual fix.
      return {"SET TimeZone='UTC'"};
    default:
      return {};
  }
}

}  // namespace lb::recon
