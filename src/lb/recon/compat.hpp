#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "lb/recon/endpoint.hpp"
#include "lb/schema.hpp"

namespace lb::recon {

// The interchange-compatibility baseline (DESIGN §17.3).
//
// Every column pair gets TWO verdicts, and collapsing them into one would be
// invariant 3's mistake a level up. The pair that proves they are orthogonal is
// `float64` -> `float64`: perfectly interchangeable, and not reliably comparable
// across two engines. The reverse exists too — `int64` -> `int32` is narrowing
// and yet compares exactly for every value that fits.

// Can the right-hand type hold every value the left can? Computed left -> right,
// because that is the replication direction. Ordered by severity: a later value
// is a worse finding, which is what lets a report sort and a caller threshold.
enum class Interchange : std::uint8_t {
  identical = 0,        // same kind, same precision and scale
  widening = 1,         // right holds everything left can, and more
  representational = 2, // values survive; semantics, sortability or indexability change
  approximating = 3,    // values survive *approximately* — rounds silently
  narrowing = 4,        // right cannot hold every left value
  incompatible = 5,     // no meaningful mapping
  missing_right = 6,    // the column is absent on the right
  missing_left = 7,     // the column exists only on the right
};

// Can these two columns be compared by the canonical rendering of §17.4?
enum class Comparability : std::uint8_t {
  exact = 0,           // canonical text agrees byte-for-byte on both engines
  normalized = 1,      // agrees after a stated normalisation (trailing-zero trim, …)
  approximate = 2,     // only within a tolerance — every float pair
  not_comparable = 3,  // JSON key order, arrays, cross-family interval
};

std::string_view to_string(Interchange v);
std::string_view to_string(Comparability v);

// `approximating` is separated from `narrowing` deliberately. A narrowing
// conversion fails loudly at some value; an approximating one succeeds on every
// value and is wrong on most of them, which is far more dangerous and is exactly
// the class of defect reconciliation exists to find.
bool is_lossy(Interchange v);

struct TypeVerdict {
  Interchange interchange = Interchange::identical;
  Comparability comparability = Comparability::exact;
  // Why, when it is not obvious from the two type names. Empty for the boring cases.
  std::string note;
};

// One side of the comparison, as much of it as the matrix needs.
struct TypeRef {
  EndpointKind engine = EndpointKind::postgres;
  LogicalType logical;
  // The engine's own spelling. Load-bearing for exactly one rule: two columns on
  // the same engine with the same declared type have nothing to disagree about,
  // which is the same argument that lets the Postgres sink `format_type` the
  // source's own OID rather than mapping it.
  std::string_view native;
};

TypeVerdict classify(const TypeRef& left, const TypeRef& right);

}  // namespace lb::recon
