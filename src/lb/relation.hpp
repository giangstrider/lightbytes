#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "lb/pgoutput/parser.hpp"

namespace lb {

// Cached relation metadata. pgoutput Relation messages are the ONLY DDL signal
// logical decoding provides — a changed definition arrives as a re-sent
// Relation message, so the cache diffs on every arrival and bumps an epoch.
// Batches carry their epoch; a change seals in-flight batches for that
// relation (DESIGN §11).
struct RelationInfo {
  std::uint32_t oid = 0;
  std::string ns;
  std::string name;
  char replident = 'd';
  std::vector<pgoutput::RelationColumn> columns;
  std::uint32_t epoch = 0;

  std::string qualified_name() const { return ns.empty() ? name : ns + "." + name; }

  // Indices of replica-identity key columns (empty when the relation has none).
  std::vector<std::size_t> key_indices() const {
    std::vector<std::size_t> out;
    for (std::size_t i = 0; i < columns.size(); ++i) {
      if (columns[i].is_key) out.push_back(i);
    }
    return out;
  }
};

enum class RelationChange {
  unchanged,   // definition identical to the cached one
  added,       // first time we have seen this relation
  evolved,     // definition changed — epoch bumped, batches must seal
};

class RelationCache {
 public:
  // Applies a Relation message; returns what changed. The returned pointer is
  // stable for the cache's lifetime (entries are heap-allocated), so batches
  // can hold it while in flight.
  std::pair<const RelationInfo*, RelationChange> apply(const pgoutput::RelationMsg& msg);

  const RelationInfo* find(std::uint32_t oid) const;
  std::size_t size() const { return entries_.size(); }

 private:
  static bool same_definition(const RelationInfo& a, const pgoutput::RelationMsg& b);

  std::map<std::uint32_t, std::unique_ptr<RelationInfo>> entries_;
};

}  // namespace lb
