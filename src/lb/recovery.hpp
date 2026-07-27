#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pg/conn.hpp"

namespace lb {

enum class SlotHealth : std::uint8_t {
  ok,           // the WAL this pipeline needs is still there
  fresh,        // nothing applied yet; the snapshot path owns this case
  invalidated,  // the WAL this pipeline needs is gone — recovery, not an error
};

// What the source says about our slot, relative to what the destination has.
struct SlotAssessment {
  SlotHealth health = SlotHealth::ok;
  std::string reason;  // for the log, the error, and `doctor`
};

// The raw facts a slot assessment is made from. Split out from the query so
// every branch is testable without a server — the decisions here are the ones
// that decide whether a whole database gets re-copied.
struct SlotFacts {
  bool exists = false;
  std::string wal_status;           // 'reserved' | 'extended' | 'unreserved' | 'lost'
  std::string invalidation_reason;  // PG16+, empty otherwise
  Lsn confirmed_flush;
};

// `watermark` is the destination's, which is the only authority on what has been
// applied. Zero means nothing has, and then no amount of missing WAL is a
// problem yet.
SlotAssessment assess_slot(const std::string& slot, const SlotFacts& facts, Lsn watermark);

std::expected<SlotFacts, Error> read_slot_facts(const pg::Conn& src, const std::string& slot);

// SQL expression yielding a slot's invalidation reason as text, '' when the
// server cannot say.
//
// The column moved, and getting it wrong is not a graceful degradation — the
// query simply errors. PG17 has `invalidation_reason`; PG16 has `conflicting`,
// a boolean that only covers conflict-with-recovery; PG13-15 have neither and
// express the same condition through wal_status = 'lost'. `status`, `doctor` and
// slot assessment all need this, so it lives in one place: it was wrong in
// `status` for exactly as long as no rig ran `status` on PG16.
std::string invalidation_reason_expr(int server_version_num);

struct RecoveryStats {
  int tables_resynced = 0;
  std::uint64_t rows_copied = 0;
  Lsn new_start;  // consistent point of the replacement slot
  std::vector<std::string> replaced_tables;
};

// Recovers from an invalidated (or vanished) slot by rebuilding every published
// table and restarting CDC from a fresh slot (DESIGN §6.3: invalidation triggers
// the re-snapshot state machine, not an error message).
//
// Order matters, and it is chosen so a crash part-way through is recoverable:
//
//   1. drop the useless slot and create a replacement -> consistent point P.
//      That pins WAL from P, so nothing written from here on can be lost.
//   2. resync every published table. Each builds its own shadow at some S >= P
//      and swaps it in, keeping the table it replaced (invariant 6) — so this
//      destroys nothing, even though it rewrites everything.
//   3. only then set the pipeline's watermark to P.
//
// Because the watermark moves last, a crash mid-recovery leaves the old
// unreachable watermark in place next to a healthy new slot — which is a state
// that still reads as invalidated, so the next start resumes recovery instead of
// streaming onto half-rebuilt tables.
std::expected<RecoveryStats, Error> recover_from_invalidation(const Config& cfg, bool verbose,
                                                              const std::atomic<bool>& stop);

}  // namespace lb
