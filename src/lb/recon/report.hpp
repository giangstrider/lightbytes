#pragma once

#include <string>

#include "lb/recon/endpoint.hpp"
#include "lb/recon/schema_diff.hpp"

namespace lb::recon {

// Rendering is separate from the comparison so the comparison can be unit-tested
// without capturing stdout, and so the JSON and the human view cannot drift into
// disagreeing about what was found.

std::string render_schema(const RelationSchema& schema, const std::string& endpoint_label);
std::string render_schema_json(const RelationSchema& schema, const std::string& endpoint_label);

std::string render_diff(const SchemaDiff& diff, const std::string& left_label,
                        const std::string& right_label);
std::string render_diff_json(const SchemaDiff& diff, const std::string& left_label,
                             const std::string& right_label);

}  // namespace lb::recon
