#pragma once

#include <cstdint>
#include <string_view>

#include "lb/schema.hpp"

namespace lb::recon {

// Native type name -> the portable logical type, per engine.
//
// The CDC paths already do this from what their protocols carry: Postgres from a
// type OID (`source/pg_types.hpp`), MySQL from a binlog type code. Neither is
// available here — reconciliation reads a catalog, so it gets names — and in one
// case the catalog knows *more* than the wire does, which is noted below.

// `information_schema.COLUMNS` for MySQL. `column_type` is the full declaration
// ("bigint unsigned"), which matters: BIGINT UNSIGNED tops out above int64.
//
// `datetime_precision` and not `scale`: information_schema reports NUMERIC_SCALE
// as NULL for every temporal column and carries the fractional-second digits in
// DATETIME_PRECISION. Reading the fsp from `scale` silently yields 0, which has
// already cost this project one bug in the snapshot path.
LogicalType logical_from_mysql(std::string_view data_type, std::string_view column_type,
                               std::int32_t precision, std::int32_t scale,
                               std::int32_t datetime_precision, std::int64_t char_length);

// `system.columns.type` for ClickHouse: "Nullable(Decimal(12, 2))",
// "LowCardinality(String)", "DateTime64(3, 'UTC')". Sets `nullable` from the
// wrapper rather than requiring a second column.
LogicalType logical_from_clickhouse(std::string_view type, bool& nullable);

}  // namespace lb::recon
