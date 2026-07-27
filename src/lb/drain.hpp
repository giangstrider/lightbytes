#pragma once

#include <chrono>
#include <cstdint>
#include <string_view>

#include "lb/batch.hpp"

namespace lb {

// Tail vs drain (DESIGN §4, principle 11).
//
// Steady state ("tail") wants small batches and low latency. Catch-up after
// downtime ("drain") replays WAL at disk speed and wants everything big: the
// same constants that are right at the tail become the pipeline's ceiling
// exactly when speed decides how much WAL piles up on the customer's primary.
//
// One controller keyed to observed slot lag scales every sizing knob, with
// hysteresis so a pipeline hovering near a threshold does not oscillate.
enum class Regime { tail, drain };

constexpr std::string_view to_string(Regime r) {
  return r == Regime::tail ? "tail" : "drain";
}

struct DrainThresholds {
  // Enter drain above this much un-applied WAL, leave below the low mark.
  std::uint64_t enter_lag_bytes = 64u << 20;   // 64 MiB
  std::uint64_t exit_lag_bytes = 8u << 20;     // 8 MiB
};

struct Sizing {
  SealPolicy seal;
  std::size_t group_commit_rows = 50000;
  std::chrono::milliseconds group_commit_linger{500};
};

class DrainController {
 public:
  explicit DrainController(DrainThresholds thresholds = {}) : thresholds_(thresholds) {}

  // Feeds observed lag (end-of-WAL minus applied watermark). Returns true when
  // the regime changed, so callers can log/meter the transition.
  bool observe(std::uint64_t lag_bytes);

  Regime regime() const { return regime_; }
  const Sizing& sizing() const { return regime_ == Regime::tail ? tail_ : drain_; }

  // Pin tail values regardless of lag (--static-sizing): some operators want
  // determinism over throughput.
  void pin_tail() { pinned_ = true; }

  static Sizing tail_defaults();
  static Sizing drain_defaults();

 private:
  DrainThresholds thresholds_;
  Regime regime_ = Regime::tail;
  bool pinned_ = false;
  Sizing tail_ = tail_defaults();
  Sizing drain_ = drain_defaults();
};

}  // namespace lb
