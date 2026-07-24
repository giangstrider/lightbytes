#include "lb/check.hpp"

#include "lb_test.hpp"

LB_TEST(pattern_matching) {
  LB_CHECK(lb::matches_pattern("public.users", "public.*"));
  LB_CHECK(lb::matches_pattern("public.users", "*.users"));
  LB_CHECK(lb::matches_pattern("public.users", "public.users"));
  LB_CHECK(lb::matches_pattern("public.user_events", "public.user_*"));
  LB_CHECK(lb::matches_pattern("anything.at.all", "*"));
  LB_CHECK(lb::matches_pattern("public.users", "*users*"));

  LB_CHECK(!lb::matches_pattern("public.users", "audit.*"));
  LB_CHECK(!lb::matches_pattern("public.users", "public.orders"));
  LB_CHECK(!lb::matches_pattern("public.users", ""));
  LB_CHECK(!lb::matches_pattern("public.usersx", "public.users"));
}

LB_TEST(table_selection_include_exclude) {
  lb::TablesConfig t;
  t.include = {"public.*"};
  t.exclude = {"public.audit_log"};

  LB_CHECK(lb::table_selected(t, "public.users"));
  LB_CHECK(!lb::table_selected(t, "public.audit_log"));  // exclude wins
  LB_CHECK(!lb::table_selected(t, "internal.stuff"));    // not included

  lb::TablesConfig empty;  // empty include = select everything
  LB_CHECK(lb::table_selected(empty, "any.table"));

  lb::TablesConfig only_exclude;
  only_exclude.exclude = {"*.tmp_*"};
  LB_CHECK(lb::table_selected(only_exclude, "public.users"));
  LB_CHECK(!lb::table_selected(only_exclude, "public.tmp_scratch"));
}

LB_TEST(check_offline_runs_config_only) {
  lb::Config cfg;
  cfg.source.dsn = "postgres://nowhere.invalid/db";
  cfg.source.publication = "pub";
  cfg.source.slot = "slot_ok";
  cfg.sink_postgres = lb::SinkPostgres{.dsn = "postgres://nowhere.invalid/sink"};

  const auto results = lb::run_preflights(cfg, /*offline=*/true);
  LB_CHECK(results.size() == 2);  // config valid + skipped live checks
  LB_CHECK(lb::exit_code_for(results) == 0);
}

LB_TEST(check_invalid_config_fails_fast) {
  lb::Config cfg;  // everything missing
  const auto results = lb::run_preflights(cfg, /*offline=*/true);
  LB_CHECK(!results.empty());
  LB_CHECK(results[0].status == lb::CheckStatus::fail);
  LB_CHECK(lb::exit_code_for(results) == lb::exit_code(lb::ErrorClass::config));
}
