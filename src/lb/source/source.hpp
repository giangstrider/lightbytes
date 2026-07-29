#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/position.hpp"
#include "lb/relation.hpp"

namespace lb::source {

struct StartInfo {
  // Where the source's log ended when streaming began. `--until-caught-up` stops
  // here, captured up front so it cannot chase a moving tail forever.
  Position end_position;
  // Pre-formatted `--verbose` lines. The source words them because only it knows
  // what its capture objects are called.
  std::vector<std::string> notes;
};

struct SourceEvent {
  // Batches sealed by this call, in commit order. Fully owned.
  std::vector<BatchPtr> sealed;
  // Relations truncated at the source. Pointers into the source's relation
  // cache, stable for its lifetime.
  std::vector<const RelationInfo*> truncated;
  // Receive quanta consumed — frames, poll responses. Reported so the pipeline's
  // throughput counter does not have to guess.
  std::uint64_t frames = 0;
};

// One CDC source.
//
// Everything returned is OWNED. A decoder whose values point into its receive
// buffer (pgoutput cells do) must discharge that contract internally, before
// returning — which is why this seam sits above the pivot rather than at the
// wire, where the lifetime rule would leak into generic code.
//
// `poll()` is one receive quantum, not one row and not one transaction. A push
// source blocks on its socket up to the timeout; a polling source (SQL Server
// CDC) runs its query when due and otherwise sleeps out the remainder. The
// driving loop is identical either way, so no source has to pretend to own a
// socket it does not have.
class ISource {
 public:
  virtual ~ISource() = default;

  // Attaches to the capture infrastructure and begins at `resume_from` — the
  // destination's watermark, which is the only authority on where to restart
  // (invariant 1). `stop` lets a slow retry abort instead of blocking shutdown.
  virtual std::expected<StartInfo, Error> start(const Position& resume_from,
                                                const std::atomic<bool>& stop) = 0;

  virtual std::expected<SourceEvent, Error> poll(std::chrono::milliseconds timeout) = 0;

  // Seals whatever has outlived its linger. The pipeline owns the cadence.
  virtual SourceEvent flush() = 0;

  // Everything at or below `durable` is now durable in the destination, so the
  // source may let its capture infrastructure release that history. Never called
  // ahead of the sink.
  virtual void acknowledge(const Position& durable) = 0;

  // Idle-path hook: somewhere for a source to do the work that only makes sense
  // when nothing is arriving, such as Postgres' heartbeat. Failures here are the
  // source's own business and must not be fatal.
  virtual void on_idle(std::chrono::steady_clock::time_point now) = 0;

  // The furthest position the source knows its log has reached. Drives lag, and
  // therefore the drain regime.
  virtual Position end_position() const = 0;

  // Rows held in memory and not yet emitted: open batches, plus any per-xid
  // staging for transactions still in flight.
  //
  // The pipeline MUST see zero here before treating "no pending batches" as
  // caught up. "Caught up" is not "nothing pending": a source can hold committed
  // rows that no sink has been offered yet, and reporting a flush position over
  // them advances the slot past rows that exist only in memory.
  virtual std::uint64_t buffered_rows() const = 0;
  virtual bool in_transaction() const = 0;

  virtual void set_seal_policy(const SealPolicy& policy) = 0;

  // Final acknowledgement at shutdown. Best-effort: the caller has already
  // stopped, and a failure here costs a re-read, not correctness.
  virtual std::expected<void, Error> finish() = 0;
};

}  // namespace lb::source
