#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "lb/schema.hpp"

namespace lb {

// Cached relation metadata, keyed by the source's relation id.
//
// A re-sent descriptor is the ONLY DDL signal most capture mechanisms provide —
// pgoutput sends a fresh Relation message, MySQL a fresh TABLE_MAP — so the
// cache diffs on every arrival and bumps an epoch rather than being told what
// changed. Batches carry their epoch; a change seals in-flight batches for that
// relation (DESIGN §11).
struct RelationInfo {
  SourceKind source = SourceKind::postgres;
  std::uint32_t oid = 0;
  std::string ns;
  std::string name;
  char replident = 'd';
  std::vector<ColumnDescriptor> columns;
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
  std::pair<const RelationInfo*, RelationChange> apply(const RelationDescriptor& msg);

  const RelationInfo* find(std::uint32_t oid) const;
  std::size_t size() const { return entries_.size(); }

 private:
  static bool same_definition(const RelationInfo& a, const RelationDescriptor& b);

  std::map<std::uint32_t, std::unique_ptr<RelationInfo>> entries_;
};

}  // namespace lb
