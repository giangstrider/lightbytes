#include "lb/relation.hpp"

namespace lb {

bool RelationCache::same_definition(const RelationInfo& a, const pgoutput::RelationMsg& b) {
  if (a.ns != b.ns || a.name != b.name || a.replident != b.replident) return false;
  if (a.columns.size() != b.columns.size()) return false;
  for (std::size_t i = 0; i < a.columns.size(); ++i) {
    const auto& x = a.columns[i];
    const auto& y = b.columns[i];
    if (x.name != y.name || x.type_oid != y.type_oid || x.typmod != y.typmod ||
        x.is_key != y.is_key) {
      return false;
    }
  }
  return true;
}

std::pair<const RelationInfo*, RelationChange> RelationCache::apply(
    const pgoutput::RelationMsg& msg) {
  auto it = entries_.find(msg.rel_oid);
  if (it == entries_.end()) {
    auto info = std::make_unique<RelationInfo>();
    info->oid = msg.rel_oid;
    info->ns = msg.ns;
    info->name = msg.name;
    info->replident = msg.replident;
    info->columns = msg.columns;
    info->epoch = 1;
    const RelationInfo* raw = info.get();
    entries_.emplace(msg.rel_oid, std::move(info));
    return {raw, RelationChange::added};
  }

  RelationInfo& existing = *it->second;
  if (same_definition(existing, msg)) {
    return {&existing, RelationChange::unchanged};
  }
  existing.ns = msg.ns;
  existing.name = msg.name;
  existing.replident = msg.replident;
  existing.columns = msg.columns;
  ++existing.epoch;
  return {&existing, RelationChange::evolved};
}

const RelationInfo* RelationCache::find(std::uint32_t oid) const {
  const auto it = entries_.find(oid);
  return it == entries_.end() ? nullptr : it->second.get();
}

}  // namespace lb
