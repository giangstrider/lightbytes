// HTTP client helpers.
//
// Only the pure parts are unit-testable without a server; the retry schedule and
// header capture are exercised end-to-end by the object-store rig, which is the
// only place a real 503 or a real `Retry-After` comes from.

#include "lb/net/http.hpp"

#include <string>

#include "lb_test.hpp"

LB_TEST(upload_timeout_scales_with_the_payload) {
  // The point of this is that a big upload is not killed for being big. A 60s
  // total timeout is fine for a control-plane call and wrong for 200 MB.
  LB_CHECK(lb::net::upload_timeout_seconds(0) == 60);
  LB_CHECK(lb::net::upload_timeout_seconds(1024) == 60);       // floor applies
  LB_CHECK(lb::net::upload_timeout_seconds(8u << 20) == 60);   // 8 MiB: still the floor
  // 200 MiB at the assumed 256 KiB/s is ~800s, comfortably above the floor.
  LB_CHECK(lb::net::upload_timeout_seconds(200u << 20) > 700);
  // Monotonic: a larger body never gets less time than a smaller one.
  LB_CHECK(lb::net::upload_timeout_seconds(500u << 20) >=
           lb::net::upload_timeout_seconds(200u << 20));
}

LB_TEST(response_headers_are_looked_up_case_normalised) {
  lb::net::HttpResponse r;
  r.status = 503;
  // The collector lowercases names, so callers ask in lowercase and do not have
  // to guess how the server capitalised it.
  r.headers["retry-after"] = "7";
  r.headers["etag"] = "\"abc123\"";

  const auto after = r.header("retry-after");
  LB_CHECK(after.has_value());
  if (after) LB_CHECK(*after == "7");
  const auto etag = r.header("etag");
  LB_CHECK(etag.has_value());
  LB_CHECK(!r.header("x-absent").has_value());
  LB_CHECK(!r.ok());
}

LB_TEST(response_ok_covers_exactly_the_2xx_range) {
  lb::net::HttpResponse r;
  for (const long s : {200L, 201L, 204L, 299L}) {
    r.status = s;
    LB_CHECK(r.ok());
  }
  for (const long s : {0L, 199L, 300L, 301L, 400L, 404L, 500L, 503L}) {
    r.status = s;
    LB_CHECK(!r.ok());
  }
}

LB_TEST(global_init_is_idempotent) {
  // Called from main before any client exists; calling it again must be free, so
  // a library-style embedder cannot break it by being careful twice.
  lb::net::global_init();
  lb::net::global_init();
  LB_CHECK(true);
}
