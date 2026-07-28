#pragma once

#include <atomic>
#include <expected>
#include <memory>
#include <string>
#include <vector>

#include "lb/check.hpp"
#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/position.hpp"
#include "lb/recovery.hpp"
#include "lb/resync.hpp"
#include "lb/setup_source.hpp"
#include "lb/snapshot.hpp"
#include "lb/source/source.hpp"
#include "lb/status.hpp"

namespace lb::source {

// Whether the source can still be resumed from a given position.
//
// A source's capture history is finite and the destination's watermark is the
// only record of what was applied, so every source has a version of "the log we
// need is gone": Postgres invalidates a slot, MySQL purges binlogs past our GTID
// set, SQL Server's cleanup job trims change tables past our LSN. They differ
// only in how you ask.
enum class ResumeHealth : std::uint8_t {
  ok,            // resume from the watermark
  fresh,         // nothing applied yet; no history is required
  history_lost,  // the source can no longer supply what the destination lacks
};

struct ResumeAssessment {
  ResumeHealth health = ResumeHealth::ok;
  std::string reason;  // for the log, the error, and `doctor`
};

// Everything a source family must be able to do, beyond streaming.
//
// One interface rather than one per verb: a source is not finished until every
// verb works for it, so the method set is closed, and splitting it would multiply
// registries for no gain. `PostgresSourceOps` is a thin adapter over the free
// functions that already implement these, which is what keeps the existing
// behaviour — and every byte of the existing output — untouched.
class SourceOps {
 public:
  virtual ~SourceOps() = default;

  virtual std::vector<CheckResult> preflight(const Config& cfg, bool offline) const = 0;
  virtual std::expected<SetupResult, Error> setup(const Config& cfg, bool dry_run) const = 0;
  virtual std::expected<SnapshotStats, Error> snapshot(const Config& cfg,
                                                      const SnapshotOptions& opts,
                                                      const std::atomic<bool>& stop) const = 0;
  virtual std::expected<PipelineStatus, Error> status(const Config& cfg) const = 0;
  virtual std::expected<ResyncStats, Error> resync(const Config& cfg, const ResyncOptions& opts,
                                                  const std::atomic<bool>& stop) const = 0;

  // Startup hooks. Asking must not change anything: `run` decides what to do
  // about a lost history from the `[recovery]` policy, not from here.
  virtual std::expected<ResumeAssessment, Error> assess_resume(
      const Config& cfg, const std::string& capture_name, const Position& watermark) const = 0;
  virtual std::expected<RecoveryStats, Error> recover(const Config& cfg, bool verbose,
                                                     const std::atomic<bool>& stop) const = 0;

  virtual std::expected<std::unique_ptr<ISource>, Error> make_source(
      const Config& cfg, const std::string& capture_name, bool for_resync,
      bool verbose) const = 0;

  // The source-side half of a resync: a shadow table populated at a consistent point,
  // plus the capture state the catch-up rounds stream from. Split out from `resync`
  // because everything after it — the rounds, the lock ordering, the constraint-name
  // dance, the swap — is source-agnostic and worth having exactly one copy of.
  virtual std::expected<std::unique_ptr<ResyncShadow>, Error> build_shadow(
      const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
      const std::atomic<bool>& stop) const = 0;
};

// The ops for a source kind. A static table, so an unimplemented kind is a
// compile-time gap rather than a runtime lookup failure.
const SourceOps& ops_for(SourceKind kind);

}  // namespace lb::source
