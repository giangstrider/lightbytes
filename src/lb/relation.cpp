#include "lb/relation.hpp"

namespace lb {

bool RelationCache::same_definition(const RelationInfo& a, const RelationDescriptor& b) {
  if (a.ns != b.ns || a.name != b.name || a.replident != b.replident) return false;
  if (a.columns.size() != b.columns.size()) return false;
  for (std::size_t i = 0; i < a.columns.size(); ++i) {
    const auto& x = a.columns[i];
    const auto& y = b.columns[i];
    if (x.name != y.name || x.source_type_id != y.source_type_id || x.source_type_mod != y.source_type_mod ||
        x.is_key != y.is_key) {
      return false;
    }
  }
  return true;
}

std::pair<const RelationInfo*, RelationChange> RelationCache::apply(
    const RelationDescriptor& msg) {
  auto it = entries_.find(msg.rel_id);
  if (it == entries_.end()) {
    auto info = std::make_unique<RelationInfo>();
    info->source = msg.source;
    info->oid = msg.rel_id;
    info->ns = msg.ns;
    info->name = msg.name;
    info->replident = msg.replident;
    info->columns = msg.columns;
    info->epoch = 1;
    const RelationInfo* raw = info.get();
    entries_.emplace(msg.rel_id, std::move(info));
    return {raw, RelationChange::added};
  }

  RelationInfo& existing = *it->second;
  if (same_definition(existing, msg)) {
    return {&existing, RelationChange::unchanged};
  }
  existing.source = msg.source;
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
