#pragma once

#include <cstddef>
#include <chrono>
#include <expected>
#include <memory>
#include <string>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/position.hpp"
#include "lb/relation.hpp"

namespace lb {
struct Config;
}

namespace lb::sink {

struct ApplyStats {
  std::size_t batches = 0;
  std::size_t rows_in = 0;       // rows received
  std::size_t rows_applied = 0;  // rows after per-PK dedup
  Position watermark;
};

// Resync mode (DESIGN §7, §11): apply exactly one source relation into a
// differently named destination table, and ignore the rest of the stream.
//
// This is what carries a shadow table from the resync snapshot's consistent
// point up to the live pipeline's position, so the swap can be a rename instead
// of a stop-the-world. The live pipeline owns every other relation and keeps
// applying to the real tables throughout.
struct RelationRedirect {
  std::string source_qualified;  // "public.orders" — the only relation applied
  std::string dst_ns;
  std::string dst_name;
};

// A destination.
//
// The contract this interface encodes is invariant 1: the destination is the sole
// authority on what has been durably applied. The pipeline advances the
// replication slot on the strength of the positions returned here and nothing
// else, so a sink that reports a position it has not made durable causes the
// source to discard WAL that was never applied. Every method that returns or
// accepts a Position is making a durability claim.
class ISink {
 public:
  virtual ~ISink() = default;

  // Creates whatever the sink needs to record progress. Called on every start,
  // so it is also where a schema migration belongs (invariant 5: recovery is the
  // startup path, and so is upgrade).
  virtual std::expected<void, Error> ensure_metadata() = 0;

  // Where to resume from. Unset means nothing has been applied. This is read
  // BEFORE the source connects, because it — not the slot's own belief — decides
  // the start position: slot state persists only at checkpoints and can rewind
  // after a publisher crash.
  virtual std::expected<Position, Error> read_watermark() = 0;

  // Applies batches in commit order, dropping any at or below the watermark
  // (the replay guard). The returned watermark must not be ahead of what is
  // durable. Where the destination allows it, the data and the progress record
  // commit together (invariant 2); where it does not, the sink documents what it
  // substitutes for that atomicity.
  virtual std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) = 0;

  // Records progress with no rows attached, and never backwards.
  //
  // Mandatory rather than optional: the pipeline calls this every ~10s while a
  // publication is quiet, and a sink that cannot move its watermark leaves the
  // slot pinning WAL that unrelated activity generated — the classic
  // CDC-caused disk-full. Returning success without persisting is worse than
  // returning an error: failure here is already treated as a deferral, whereas a
  // false success advances the slot past data the destination does not have.
  virtual std::expected<void, Error> advance_watermark(const Position& pos) = 0;

  // Prepares the destination for a relation, if it needs preparing. A sink with
  // no schema (an object store) may do nothing and succeed.
  virtual std::expected<void, Error> ensure_target_table(const RelationInfo& rel) = 0;

  // Switches this sink into resync mode; false if it cannot, which makes
  // `resync` refuse rather than silently apply to the wrong table. A boolean
  // capability answer rather than an RTTI check, so it is testable.
  virtual bool set_redirect(RelationRedirect) { return false; }

  // One line for `--verbose`, e.g. "PostgreSQL 16 (MERGE)".
  virtual std::string describe() const = 0;

  // How often the pipeline may advance the watermark while nothing is arriving. Ten seconds
  // suits a sink where the write is free; it is ruinous for one that bills a minimum per
  // statement — on-demand BigQuery charges ~10 MB per query, so a ten-second idle advance is
  // ~86k billed queries a day for a pipeline with nothing to do.
  //
  // This is a cost decision, never a correctness one: a sink still must not report success
  // without persisting, and a longer interval only means the source's log is pinned for
  // longer. A source that pins nothing (a MySQL binlog) is unaffected either way.
  virtual std::chrono::seconds idle_watermark_interval() const {
    return std::chrono::seconds(10);
  }
};

// Builds the sink the config selects.
std::expected<std::unique_ptr<ISink>, Error> make_sink(const Config& cfg,
                                                      std::string pipeline_id);

}  // namespace lb::sink
