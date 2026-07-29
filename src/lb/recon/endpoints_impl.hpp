#pragma once

#include <expected>
#include <memory>

#include "lb/recon/endpoint.hpp"

// One factory per engine, so a new endpoint family is a new translation unit
// rather than another branch in a growing switch.
namespace lb::recon {

std::expected<std::unique_ptr<IEndpoint>, Error> make_postgres_endpoint(const EndpointSpec& spec);
std::expected<std::unique_ptr<IEndpoint>, Error> make_mysql_endpoint(const EndpointSpec& spec);
std::expected<std::unique_ptr<IEndpoint>, Error> make_clickhouse_endpoint(const EndpointSpec& spec);
std::expected<std::unique_ptr<IEndpoint>, Error> make_csv_endpoint(const EndpointSpec& spec);
std::expected<std::unique_ptr<IEndpoint>, Error> make_parquet_endpoint(const EndpointSpec& spec);
std::expected<std::unique_ptr<IEndpoint>, Error> make_duckdb_endpoint(const EndpointSpec& spec);

}  // namespace lb::recon
