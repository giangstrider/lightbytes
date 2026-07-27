#include "lb/resync.hpp"

#include <atomic>
#include <string>

#include "lb_test.hpp"

// The swap itself needs two live servers and a running pipeline — that is the
// resync rig's job. What is worth pinning down here is the naming rule and the
// refusals, because both happen before any connection is made and both are
// cheap to get wrong.

namespace {

lb::Config config_with_sink() {
  lb::Config cfg;
  cfg.source.dsn = "postgres://127.0.0.1:1/nonexistent?connect_timeout=1";
  cfg.source.publication = "lightbytes_pub";
  cfg.source.slot = "lightbytes_main";
  cfg.sink_postgres = lb::SinkPostgres{.dsn = "postgres://127.0.0.1:1/nonexistent"};
  return cfg;
}

}  // namespace

LB_TEST(resync_slot_name_stays_inside_the_postgres_limit) {
  LB_CHECK(lb::resync_slot_name("lightbytes_main") == "lightbytes_main_rs");

  // A slot name may be 63 characters, and the config validator allows exactly
  // that — so the derived name has to truncate rather than hand the server a
  // name it will reject.
  const std::string longest(63, 'a');
  const auto derived = lb::resync_slot_name(longest);
  LB_CHECK(derived.size() == 63);
  LB_CHECK(derived.substr(60) == "_rs");
  LB_CHECK(lb::is_valid_slot_name(derived));

  // One under the limit still truncates by exactly what it must.
  const auto near = lb::resync_slot_name(std::string(61, 'b'));
  LB_CHECK(near.size() == 63);
  LB_CHECK(lb::is_valid_slot_name(near));
}

LB_TEST(resync_requires_a_schema_qualified_table) {
  std::atomic<bool> stop{false};
  const auto cfg = config_with_sink();

  lb::ResyncOptions opts;
  opts.table = "orders";  // no schema
  const auto bare = lb::run_resync(cfg, opts, stop);
  LB_CHECK(!bare.has_value());
  if (!bare) {
    LB_CHECK(bare.error().cls == lb::ErrorClass::config);
    // The message has to name the fix, not just the problem.
    LB_CHECK(bare.error().message.find("public.orders") != std::string::npos);
  }

  // A trailing or leading dot is not a qualification either.
  opts.table = "orders.";
  LB_CHECK(!lb::run_resync(cfg, opts, stop).has_value());
  opts.table = ".orders";
  LB_CHECK(!lb::run_resync(cfg, opts, stop).has_value());
}

LB_TEST(resync_refuses_without_a_postgres_sink) {
  std::atomic<bool> stop{false};
  lb::Config cfg = config_with_sink();
  cfg.sink_postgres.reset();

  lb::ResyncOptions opts;
  opts.table = "public.orders";
  const auto r = lb::run_resync(cfg, opts, stop);
  LB_CHECK(!r.has_value());
  if (!r) LB_CHECK(r.error().cls == lb::ErrorClass::config);
}
