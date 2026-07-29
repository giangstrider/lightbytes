#pragma once

#include <atomic>
#include <expected>
#include <memory>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/resync.hpp"

namespace lb::mysql {

// The MySQL source's half of a resync: a shadow table populated at a consistent point,
// plus the name the catch-up rounds record their progress under.
//
// Unlike Postgres there is no resync slot, so nothing pins the binlog for the duration.
// That difference is real and is not hidden: if the source purges past the shadow's point
// while the rounds are running, the catch-up fails on its own resume check rather than
// swapping in a table with a hole. The concurrent-resync guard, which Postgres gets free
// from `DROP_REPLICATION_SLOT fails while in use`, comes from a destination advisory lock
// held for the whole operation.
std::expected<std::unique_ptr<ResyncShadow>, Error> build_resync_shadow(
    const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
    const std::atomic<bool>& stop);

}  // namespace lb::mysql
