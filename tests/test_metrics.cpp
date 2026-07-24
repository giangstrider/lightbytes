#include "lb/metrics.hpp"

#include <string>

#include "lb_test.hpp"

LB_TEST(metrics_counter_accumulates) {
  lb::MetricsRegistry reg;
  reg.counter("lb_frames_total").add();
  reg.counter("lb_frames_total").add(2);
  LB_CHECK(reg.counter("lb_frames_total").value() == 3);
}

LB_TEST(metrics_gauge_sets) {
  lb::MetricsRegistry reg;
  reg.gauge("lb_slot_lag_bytes").set(4096);
  LB_CHECK(reg.gauge("lb_slot_lag_bytes").value() == 4096);
  reg.gauge("lb_slot_lag_bytes").set(0);
  LB_CHECK(reg.gauge("lb_slot_lag_bytes").value() == 0);
}

LB_TEST(metrics_render_prometheus_text) {
  lb::MetricsRegistry reg;
  reg.counter("lb_batches_total").add(7);
  reg.gauge("lb_ring_occupancy").set(42);
  const std::string out = reg.render();
  LB_CHECK(out.find("# TYPE lb_batches_total counter\n") != std::string::npos);
  LB_CHECK(out.find("lb_batches_total 7\n") != std::string::npos);
  LB_CHECK(out.find("# TYPE lb_ring_occupancy gauge\n") != std::string::npos);
  LB_CHECK(out.find("lb_ring_occupancy 42\n") != std::string::npos);
}
