#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace lb::mysql {

// A GTID set: per-source-UUID, a sorted list of half-open transaction ranges.
//
// This is the position a MySQL pipeline resumes from, and the reason a MySQL
// position is not a scalar. The engine's `Position` carries a monotone surrogate
// for ordering, but resumption and the "is the history we need still there?"
// question are both set operations, which is what this type provides.
//
// Text form is MySQL's own: `uuid:1-5:8-9,uuid2:1-3`, which is what
// `gtid_executed` and `gtid_purged` return and what `COM_BINLOG_DUMP_GTID` takes.
//
// `to_string()` emits the compact form. The server's own rendering of a
// multi-source set puts a NEWLINE after each comma — verified, not assumed: that is
// what `GTID_SUBTRACT` returns — so parsing tolerates whitespace, and comparing two
// renderings byte-for-byte is the wrong test. Compare sets.
//
// The set semantics here are checked against `GTID_SUBSET` and `GTID_SUBTRACT` on a
// live server, because MySQL is the authority on what a GTID set means: those are
// the functions it uses itself to decide whether a replica may connect.
class GtidSet {
 public:
  // Half-open [start, end): interval 1-5 in MySQL's text form is {1,5+1} here, so
  // adjacency and merging are ordinary arithmetic rather than off-by-one traps.
  struct Interval {
    std::uint64_t start = 0;
    std::uint64_t end = 0;

    bool contains(std::uint64_t n) const { return n >= start && n < end; }
    friend bool operator==(const Interval&, const Interval&) = default;
  };

  GtidSet() = default;

  // Parses MySQL's text form. Whitespace and newlines are tolerated, because
  // `SHOW MASTER STATUS` wraps long sets. Returns nullopt on anything malformed
  // rather than silently dropping a UUID — a partially parsed position would
  // resume from the wrong place.
  static std::optional<GtidSet> parse(std::string_view text);

  std::string to_string() const;
  bool empty() const;
  std::size_t uuid_count() const { return sources_.size(); }

  void add(std::string_view uuid, std::uint64_t transaction);
  void add_interval(std::string_view uuid, std::uint64_t start, std::uint64_t end);

  bool contains(std::string_view uuid, std::uint64_t transaction) const;
  // True when every transaction in `other` is also here.
  bool contains_all(const GtidSet& other) const;
  // Everything in `other` that is not here. Empty means `other` adds nothing.
  GtidSet difference(const GtidSet& other) const;
  void merge(const GtidSet& other);

  const std::map<std::string, std::vector<Interval>>& sources() const { return sources_; }

  friend bool operator==(const GtidSet& a, const GtidSet& b) { return a.sources_ == b.sources_; }

 private:
  // Keeps each UUID's intervals sorted and coalesced, so equality is structural and
  // `1-2:3-4` compares equal to `1-4`.
  static void insert_interval(std::vector<Interval>& into, Interval add);

  std::map<std::string, std::vector<Interval>> sources_;
};

}  // namespace lb::mysql
