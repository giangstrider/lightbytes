#include "lb/error.hpp"

#include <set>

#include "lb_test.hpp"

LB_TEST(error_exit_codes_are_stable) {
  // These values are part of the operational contract — scripts match on them.
  LB_CHECK(lb::exit_code(lb::ErrorClass::ok) == 0);
  LB_CHECK(lb::exit_code(lb::ErrorClass::config) == 10);
  LB_CHECK(lb::exit_code(lb::ErrorClass::source_connectivity) == 11);
  LB_CHECK(lb::exit_code(lb::ErrorClass::source_privilege) == 12);
  LB_CHECK(lb::exit_code(lb::ErrorClass::slot) == 13);
  LB_CHECK(lb::exit_code(lb::ErrorClass::decode) == 14);
  LB_CHECK(lb::exit_code(lb::ErrorClass::schema_drift) == 15);
  LB_CHECK(lb::exit_code(lb::ErrorClass::sink_connectivity) == 16);
  LB_CHECK(lb::exit_code(lb::ErrorClass::sink_apply) == 17);
  LB_CHECK(lb::exit_code(lb::ErrorClass::data_quality) == 18);
  LB_CHECK(lb::exit_code(lb::ErrorClass::resource) == 19);
  LB_CHECK(lb::exit_code(lb::ErrorClass::internal) == 20);
}

LB_TEST(error_names_are_unique_and_nonempty) {
  const lb::ErrorClass all[] = {
      lb::ErrorClass::ok,           lb::ErrorClass::config,
      lb::ErrorClass::source_connectivity, lb::ErrorClass::source_privilege,
      lb::ErrorClass::slot,         lb::ErrorClass::decode,
      lb::ErrorClass::schema_drift, lb::ErrorClass::sink_connectivity,
      lb::ErrorClass::sink_apply,   lb::ErrorClass::data_quality,
      lb::ErrorClass::resource,     lb::ErrorClass::internal,
  };
  std::set<std::string_view> names;
  for (const auto c : all) {
    const auto name = lb::to_string(c);
    LB_CHECK(!name.empty());
    LB_CHECK(name != "unknown");
    names.insert(name);
  }
  LB_CHECK(names.size() == std::size(all));
}
