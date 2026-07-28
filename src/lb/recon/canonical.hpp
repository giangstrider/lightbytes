#pragma once

#include <expected>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/endpoint.hpp"

namespace lb::recon {

// Canonical rendering (DESIGN §17.4).
//
// Two rows are equal when their columns render to identical text under one
// shared canonical form, and each engine is told in its own SQL how to produce
// it. This is the entire correctness surface of the data comparison: get one
// rule wrong and recon reports drift on a healthy pipeline, which is worse than
// useless because it trains the operator to ignore the alert.
//
// Everything here is a pure function of a column description, so it is
// unit-testable — but a unit test can only check that we emit the SQL we meant
// to. Whether three engines agree about what that SQL *produces* is settled by
// `run_recon_canonical_rig.sh`, which loads one hostile fixture into all three
// and requires every `md5(row_canon)` to match every other and to match a
// rendering computed independently in Python. Agreeing with ourselves is not
// evidence.

struct CanonicalOptions {
  // Decimal places a floating-point column is rounded to before hashing.
  //
  // A digest cannot carry a tolerance — it is exact by construction — so what
  // `float_tolerance` buys is a *rounding*, and two values on opposite sides of
  // a rounding boundary still hash differently however close they are. Said out
  // loud because the difference is real and the config keyword suggests
  // otherwise.
  int float_places = 9;
  // Compare JSON as raw text. Off by default: object key order and whitespace
  // are preserved nowhere. Postgres `jsonb` is exempt — it stores a canonical
  // form — and is compared regardless.
  bool json_as_text = false;
  // Right-trim CHAR(n) padding. On by default, because the two engines disagree
  // about whether the padding is even there.
  bool trim_char_padding = true;
};

// The canonical text expression for one column, in `engine`'s own SQL.
//
// Fails rather than inventing a rendering for a column the matrix calls
// not-comparable. A caller that wants those columns skipped must skip them; this
// will not quietly substitute something plausible.
std::expected<std::string, Error> canonical_expr(EndpointKind engine, const ColumnInfo& col,
                                                 const CanonicalOptions& opts);

// Length-prefixed concatenation of per-column expressions:
//
//     ⨁ ( octet_length(v) || ':' || v ),  NULL -> "-1:",  "" -> "0:"
//
// Length prefixing removes the delimiter-escaping problem completely — ('ab','c')
// and ('a','bc') cannot collide — and gives NULL a representation no value can
// forge, which is invariant 3's discipline applied to comparison. Byte counts,
// not character counts: that is the only measure the engines agree on for
// multibyte text.
std::string concat_canonical(EndpointKind engine, const std::vector<std::string>& exprs);

// md5 of an expression as lowercase hex. Every engine has MD5; none of them
// agrees with any other on anything faster.
std::string md5_hex(EndpointKind engine, const std::string& expr);

std::string quote_ident(EndpointKind engine, std::string_view name);
std::string quote_literal(EndpointKind engine, std::string_view value);

// The ORDER BY term for a key column, forcing byte ordering where the column is
// textual (DESIGN §17.5). A merge join whose comparator disagrees with either
// engine's ORDER BY walks past matching rows and reports every one of them as
// missing on *both* sides, with no error anywhere — so this is not an
// optimisation, it is the thing that makes the join correct.
std::string order_term(EndpointKind engine, const ColumnInfo& col);

// Session settings a connection must carry before any canonical expression is
// evaluated on it. Empty for engines that need none.
//
// MySQL needs both: TIMESTAMP is stored as UTC and rendered in the session zone,
// and MD5 hashes the bytes of whatever charset the string is in — which the
// handshake takes from the *server's* default, so it is not necessarily UTF-8.
std::vector<std::string> session_setup(EndpointKind engine);

}  // namespace lb::recon
