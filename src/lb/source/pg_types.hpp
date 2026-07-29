#pragma once

#include <cstdint>

#include "lb/schema.hpp"

namespace lb::source {

// Maps a Postgres type OID (plus typmod, where the OID alone is not enough) onto
// the portable logical type.
//
// Only built-in OIDs are mapped, because only those are stable: they are
// compiled into the server and identical on every installation. Extension and
// user-defined types get OIDs from a sequence at CREATE time, so the same OID
// means different things on two servers — those return `source_native`, and a
// cross-family sink renders them as text rather than guessing.
//
// Nothing in the Pg→Pg path consults this: that sink renders DDL from the source
// OID directly via the destination's own `format_type`, which cannot be improved
// upon. This exists for sinks that have no Postgres to ask.
LogicalType logical_type_from_pg(std::uint32_t type_oid, std::int32_t typmod);

}  // namespace lb::source
