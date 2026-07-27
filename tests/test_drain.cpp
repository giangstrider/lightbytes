#include "lb/drain.hpp"

#include "lb_test.hpp"

LB_TEST(drain_starts_at_tail) {
  lb::DrainController c;
  LB_CHECK(c.regime() == lb::Regime::tail);
  LB_CHECK(c.sizing().seal.max_rows == 4096);
  LB_CHECK(c.sizing().group_commit_rows == 50000);
}

LB_TEST(drain_enters_and_leaves_with_hysteresis) {
  lb::DrainThresholds t;
  t.enter_lag_bytes = 64u << 20;
  t.exit_lag_bytes = 8u << 20;
  lb::DrainController c(t);

  LB_CHECK(!c.observe(1u << 20));           // well below: stay at tail
  LB_CHECK(c.regime() == lb::Regime::tail);

  LB_CHECK(!c.observe(63u << 20));          // just under the enter mark
  LB_CHECK(c.regime() == lb::Regime::tail);

  LB_CHECK(c.observe(64u << 20));           // crosses: transition reported
  LB_CHECK(c.regime() == lb::Regime::drain);
  LB_CHECK(c.sizing().seal.max_rows > 4096);
  LB_CHECK(c.sizing().group_commit_rows > 50000);

  // Between the marks it must NOT flap back — that is the whole point of
  // separate enter/exit thresholds.
  LB_CHECK(!c.observe(30u << 20));
  LB_CHECK(c.regime() == lb::Regime::drain);
  LB_CHECK(!c.observe(9u << 20));
  LB_CHECK(c.regime() == lb::Regime::drain);

  LB_CHECK(c.observe(8u << 20));            // at/below exit mark: back to tail
  LB_CHECK(c.regime() == lb::Regime::tail);
  LB_CHECK(c.sizing().seal.max_rows == 4096);
}

LB_TEST(drain_pin_tail_disables_the_controller) {
  lb::DrainController c;
  c.pin_tail();
  LB_CHECK(!c.observe(10ull << 30));  // 10 GiB of lag
  LB_CHECK(c.regime() == lb::Regime::tail);
  LB_CHECK(c.sizing().seal.max_rows == 4096);
}

LB_TEST(drain_sizing_widens_dedup_window) {
  // The drain window must be large enough that a hot key updated many times
  // collapses to one apply instead of one per small batch.
  const auto tail = lb::DrainController::tail_defaults();
  const auto drain = lb::DrainController::drain_defaults();
  LB_CHECK(drain.group_commit_rows >= tail.group_commit_rows * 10);
  LB_CHECK(drain.seal.max_bytes > tail.seal.max_bytes);
  LB_CHECK(drain.seal.linger > tail.seal.linger);
}
