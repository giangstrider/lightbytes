#include "lb/drain.hpp"

namespace lb {

Sizing DrainController::tail_defaults() {
  Sizing s;
  s.seal.max_rows = 4096;
  s.seal.max_bytes = 8u << 20;
  s.seal.linger = std::chrono::milliseconds(200);
  s.group_commit_rows = 50000;
  s.group_commit_linger = std::chrono::milliseconds(500);
  return s;
}

Sizing DrainController::drain_defaults() {
  Sizing s;
  // Bigger batches amortize per-batch fixed costs, and — the larger effect —
  // widen the per-PK dedup window: a row updated 100 times across a backlog
  // is applied once per window, not once per batch.
  s.seal.max_rows = 262144;
  s.seal.max_bytes = 128u << 20;
  s.seal.linger = std::chrono::milliseconds(2000);
  s.group_commit_rows = 1000000;
  s.group_commit_linger = std::chrono::milliseconds(5000);
  return s;
}

bool DrainController::observe(std::uint64_t lag_bytes) {
  if (pinned_) return false;
  const Regime before = regime_;
  // Hysteresis: separate enter/exit marks keep a pipeline sitting near the
  // threshold from flapping between regimes every poll.
  if (regime_ == Regime::tail) {
    if (lag_bytes >= thresholds_.enter_lag_bytes) regime_ = Regime::drain;
  } else {
    if (lag_bytes <= thresholds_.exit_lag_bytes) regime_ = Regime::tail;
  }
  return regime_ != before;
}

}  // namespace lb
