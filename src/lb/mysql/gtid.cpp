#include "lb/mysql/gtid.hpp"

#include <algorithm>
#include <charconv>
#include <cctype>

namespace lb::mysql {
namespace {

std::string_view trim(std::string_view s) {
  while (!s.empty() && (std::isspace(static_cast<unsigned char>(s.front())) != 0)) {
    s.remove_prefix(1);
  }
  while (!s.empty() && (std::isspace(static_cast<unsigned char>(s.back())) != 0)) {
    s.remove_suffix(1);
  }
  return s;
}

// A source UUID is 8-4-4-4-12 lowercase hex. Validated because a typo would
// otherwise become a distinct source and silently resume from nothing.
bool valid_uuid(std::string_view s) {
  if (s.size() != 36) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (c != '-') return false;
      continue;
    }
    const bool hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    if (!hex) return false;
  }
  return true;
}

std::optional<std::uint64_t> to_u64(std::string_view s) {
  s = trim(s);
  if (s.empty()) return std::nullopt;
  std::uint64_t v = 0;
  const auto res = std::from_chars(s.data(), s.data() + s.size(), v);
  if (res.ec != std::errc{} || res.ptr != s.data() + s.size()) return std::nullopt;
  return v;
}

std::string lower(std::string_view s) {
  std::string out(s);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

}  // namespace

void GtidSet::insert_interval(std::vector<Interval>& into, Interval add) {
  if (add.end <= add.start) return;
  into.push_back(add);
  std::sort(into.begin(), into.end(),
            [](const Interval& a, const Interval& b) { return a.start < b.start; });
  // Coalesce, so `1-2:3-4` and `1-4` are the same set and compare equal.
  std::vector<Interval> merged;
  for (const auto& iv : into) {
    if (!merged.empty() && iv.start <= merged.back().end) {
      merged.back().end = std::max(merged.back().end, iv.end);
    } else {
      merged.push_back(iv);
    }
  }
  into = std::move(merged);
}

std::optional<GtidSet> GtidSet::parse(std::string_view text) {
  GtidSet out;
  text = trim(text);
  if (text.empty()) return out;  // an empty set is valid: nothing executed yet

  std::size_t pos = 0;
  while (pos <= text.size()) {
    const auto comma = text.find(',', pos);
    auto entry = trim(text.substr(pos, comma == std::string_view::npos ? std::string_view::npos
                                                                       : comma - pos));
    pos = comma == std::string_view::npos ? text.size() + 1 : comma + 1;
    if (entry.empty()) {
      if (pos > text.size()) break;
      continue;
    }

    const auto colon = entry.find(':');
    if (colon == std::string_view::npos) return std::nullopt;  // a UUID with no intervals
    const auto uuid = trim(entry.substr(0, colon));
    if (!valid_uuid(uuid)) return std::nullopt;
    auto& intervals = out.sources_[lower(uuid)];

    std::size_t ip = colon + 1;
    while (ip <= entry.size()) {
      const auto next = entry.find(':', ip);
      auto range = trim(entry.substr(ip, next == std::string_view::npos ? std::string_view::npos
                                                                       : next - ip));
      ip = next == std::string_view::npos ? entry.size() + 1 : next + 1;
      if (range.empty()) continue;
      const auto dash = range.find('-');
      if (dash == std::string_view::npos) {
        const auto n = to_u64(range);
        if (!n || *n == 0) return std::nullopt;  // transaction numbers start at 1
        insert_interval(intervals, {*n, *n + 1});
      } else {
        const auto lo = to_u64(range.substr(0, dash));
        const auto hi = to_u64(range.substr(dash + 1));
        if (!lo || !hi || *lo == 0 || *hi < *lo) return std::nullopt;
        insert_interval(intervals, {*lo, *hi + 1});
      }
      if (ip > entry.size()) break;
    }
    if (intervals.empty()) return std::nullopt;  // "uuid:" with nothing after it
    if (pos > text.size()) break;
  }
  return out;
}

std::string GtidSet::to_string() const {
  std::string out;
  for (const auto& [uuid, intervals] : sources_) {
    if (intervals.empty()) continue;
    if (!out.empty()) out.push_back(',');
    out += uuid;
    for (const auto& iv : intervals) {
      out.push_back(':');
      out += std::to_string(iv.start);
      // A single transaction is written as `n`, not `n-n`, matching MySQL.
      if (iv.end - iv.start > 1) {
        out.push_back('-');
        out += std::to_string(iv.end - 1);
      }
    }
  }
  return out;
}

bool GtidSet::empty() const {
  return std::all_of(sources_.begin(), sources_.end(),
                     [](const auto& e) { return e.second.empty(); });
}

void GtidSet::add(std::string_view uuid, std::uint64_t transaction) {
  add_interval(uuid, transaction, transaction + 1);
}

void GtidSet::add_interval(std::string_view uuid, std::uint64_t start, std::uint64_t end) {
  insert_interval(sources_[lower(uuid)], {start, end});
}

bool GtidSet::contains(std::string_view uuid, std::uint64_t transaction) const {
  const auto it = sources_.find(lower(uuid));
  if (it == sources_.end()) return false;
  return std::any_of(it->second.begin(), it->second.end(),
                     [&](const Interval& iv) { return iv.contains(transaction); });
}

bool GtidSet::contains_all(const GtidSet& other) const {
  for (const auto& [uuid, intervals] : other.sources_) {
    const auto it = sources_.find(uuid);
    if (it == sources_.end()) {
      if (!intervals.empty()) return false;
      continue;
    }
    for (const auto& want : intervals) {
      // Every transaction in `want` must be covered. Intervals here are coalesced
      // and sorted, so one covering interval is enough.
      const bool covered = std::any_of(it->second.begin(), it->second.end(), [&](const Interval& have) {
        return have.start <= want.start && have.end >= want.end;
      });
      if (!covered) return false;
    }
  }
  return true;
}

GtidSet GtidSet::difference(const GtidSet& other) const {
  // Everything in `other` that is not in `*this`, transaction by transaction at the
  // interval level.
  GtidSet out;
  for (const auto& [uuid, intervals] : other.sources_) {
    const auto it = sources_.find(uuid);
    for (const auto& want : intervals) {
      if (it == sources_.end()) {
        out.add_interval(uuid, want.start, want.end);
        continue;
      }
      std::uint64_t cursor = want.start;
      for (const auto& have : it->second) {
        if (have.end <= cursor) continue;
        if (have.start >= want.end) break;
        if (have.start > cursor) out.add_interval(uuid, cursor, std::min(have.start, want.end));
        cursor = std::max(cursor, have.end);
        if (cursor >= want.end) break;
      }
      if (cursor < want.end) out.add_interval(uuid, cursor, want.end);
    }
  }
  return out;
}

void GtidSet::merge(const GtidSet& other) {
  for (const auto& [uuid, intervals] : other.sources_) {
    for (const auto& iv : intervals) insert_interval(sources_[uuid], iv);
  }
}

}  // namespace lb::mysql
