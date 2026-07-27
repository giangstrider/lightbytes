#include "lb/heartbeat.hpp"

#include <chrono>

#include "lb_test.hpp"

using namespace std::chrono_literals;

// The emit itself needs a live server (that is the heartbeat rig's job). What is
// worth pinning down without one is the shape of the statement and the gating,
// because both are easy to get subtly wrong and neither shows up as a crash.

LB_TEST(heartbeat_emits_a_transactional_message_with_bound_parameters) {
  const auto sql = lb::Heartbeat::emit_sql();
  // Transactional: pgoutput only forwards the message itself from PG14 on, so
  // the surrounding commit is what carries the heartbeat on PG13.
  LB_CHECK(sql.find("pg_logical_emit_message(true, $1, $2)") != std::string::npos);
  // The returned LSN is the whole point — it is what makes the round trip
  // observable. Dropping the cast would hand back an unparsable value.
  LB_CHECK(sql.find("::text") != std::string::npos);
  // Prefix and content are bound, never interpolated: a pipeline id is
  // user-supplied text.
  LB_CHECK(sql.find(std::string(lb::Heartbeat::kPrefix)) == std::string::npos);
}

LB_TEST(heartbeat_content_identifies_the_pipeline_and_the_sequence) {
  auto hb = lb::Heartbeat::create("postgres://unused", "lightbytes_main", 30s);
  LB_CHECK(hb.content(1) == "lightbytes_main:1");
  LB_CHECK(hb.content(42) == "lightbytes_main:42");
}

LB_TEST(heartbeat_zero_interval_is_off_not_an_error) {
  auto hb = lb::Heartbeat::create("postgres://unused", "p", 0s);
  LB_CHECK(!hb.enabled());
  // A disabled heartbeat must never touch the network, even with an unusable
  // DSN: callers are allowed to be branch-free.
  const auto emitted = hb.maybe_emit(std::chrono::steady_clock::now());
  LB_CHECK(emitted.has_value());
  LB_CHECK(emitted.has_value() && !emitted->has_value());
}

LB_TEST(heartbeat_respects_the_interval_before_it_ever_connects) {
  // An unroutable DSN with a short connect timeout: the first call is due and
  // must fail, the second is not due and must not even try.
  auto hb = lb::Heartbeat::create("postgres://127.0.0.1:1/nonexistent?connect_timeout=1",
                                  "p", 60s);
  LB_CHECK(hb.enabled());
  const auto t0 = std::chrono::steady_clock::now();
  const auto first = hb.maybe_emit(t0);
  LB_CHECK(!first.has_value());  // nothing is listening on port 1

  // One second later the 60s interval has not elapsed: no attempt, no error.
  const auto second = hb.maybe_emit(t0 + 1s);
  LB_CHECK(second.has_value());
  LB_CHECK(second.has_value() && !second->has_value());
}

LB_TEST(heartbeat_gives_up_after_repeated_failures) {
  auto hb = lb::Heartbeat::create("postgres://127.0.0.1:1/nonexistent?connect_timeout=1",
                                  "p", 1s);
  auto t = std::chrono::steady_clock::now();
  for (int i = 0; i < 3; ++i) {
    LB_CHECK(!hb.maybe_emit(t).has_value());
    t += 2s;
  }
  // A missing EXECUTE privilege looks exactly like this; retrying it forever
  // would only fill the log, so it stops and says why.
  LB_CHECK(!hb.enabled());
  LB_CHECK(!hb.disabled_reason().empty());
  LB_CHECK(hb.maybe_emit(t + 10s).has_value());  // and stays quiet afterwards
}
