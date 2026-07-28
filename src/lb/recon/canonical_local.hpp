#pragma once

#include <expected>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/canonical.hpp"
#include "lb/recon/endpoint.hpp"

namespace lb::recon {

// The canonical rendering again, in C++ this time, for endpoints that cannot be
// asked to compute it themselves — a CSV has no SQL engine.
//
// A second implementation of §17.4 is a liability by construction: two renderers
// that must agree about every value is the same shape as the snapshot and CDC
// paths that once disagreed about `DATETIME(3)`. It is not verified by reading
// it against `canonical.cpp`. It is verified by exporting a Postgres table to
// CSV and requiring `recon rows` between the table and its own export to find
// nothing — which fails the moment the two renderers diverge on any value that
// table happens to hold.

// Renders one already-textual value to the canonical form for `col`'s type.
// nullopt in, nullopt out. Fails for a type with no canonical rendering, the
// same as the SQL side.
std::expected<std::optional<std::string>, Error> canonical_value(
    const ColumnInfo& col, const std::optional<std::string>& raw, const CanonicalOptions& opts);

// Length-prefixed assembly, matching `concat_canonical` exactly:
//   ⨁ ( octet_length(v) || ':' || v ),  NULL -> "-1:",  "" -> "0:"
std::string concat_canonical_local(const std::vector<std::optional<std::string>>& values);

// Lowercase hex md5, matching what every engine's `md5()` produces.
std::string md5_hex_local(std::string_view data);

}  // namespace lb::recon
