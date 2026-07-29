#pragma once

#include <cstddef>
#include <string>

#include "lb/config.hpp"

namespace lb::recon {

// Which side an `inspect` reads.
enum class Side { left, right };

struct Options {
  std::string table;        // "public.orders", or the left name for a pair
  std::string right_table;  // overrides the right's name when it differs
  std::string left_uri;     // ad-hoc endpoints, for use with no config file
  std::string right_uri;
  Side side = Side::left;
  bool json = false;
  bool list = false;   // inspect with no --table: enumerate relations
  bool force = false;  // proceed past a blocker

  // Data comparison.
  bool explain = false;        // second pass: name the columns that differ
  std::size_t max_diffs = 20;  // bound on keys sampled, explained and rechecked
  std::size_t page = 10000;    // rows per round trip; memory is O(this)
  std::string where;           // shared predicate, applied verbatim to both sides
  int recheck_after = -1;      // seconds; <0 disables the second look
  // Compare as multisets, with no key at all. Answers "the same rows?" exactly
  // and names differing rows by content rather than by identity.
  bool keyless = false;
  // Print repair statements to stdout. Never applies them.
  bool emit_repair_sql = false;
  std::string spill_dir;
  std::size_t spill_budget = 0;
  // Print the scan SQL for both sides and stop. The differential rig runs that
  // exact text against each engine and against Python, which is the only way to
  // check the canonical rendering against something that is not us.
  bool print_sql = false;
  // Write every difference to a file, unbounded. The counts on stdout stay —
  // "2 of 2,000,000" and "1,999,998 of 2,000,000" need very different responses
  // and neither should require `wc -l` to tell apart.
  std::string out_path;
  std::string out_format = "csv";  // csv | ndjson
  // Rows per value-fetch round trip when --explain is writing to a file.
  std::size_t explain_batch = 500;
  // `recon schema` prints only the columns that differ unless this is set.
  bool show_all_columns = false;

  // Canonical-rendering overrides. These existed as struct fields from the
  // start and were described in DESIGN §17 as command-line options; they were
  // not actually reachable from the command line, which made the design a
  // promise rather than a description. One of them, `--json-mode text`, is
  // named by a runtime error message — so the error told the reader to use a
  // flag that did not exist.
  bool json_as_text = false;
  int float_places = 0;        // 0 = leave the default / tolerance-derived value
  bool keep_char_padding = false;
  // "", "left", "right", "none" — overrides which side's types an untyped
  // endpoint adopts.
  std::string adopt_schema;
  // Shard bounds as `(lo, hi]` — lo exclusive, hi inclusive, so consecutive
  // ranges tile with no row falling in a gap. Canonical key text, comma-separated
  // for a composite key. Key ordering is what makes these possible at all.
  std::string resume_from;
  std::string key_range;
};

// `recon keys` compares membership only; `recon rows` also hashes the payload.
// One engine, two projections.
enum class Mode { keys, rows };

// Both return the process exit code, having already written to stdout/stderr:
// 0 clean, 21 differences, 22 blocked, or an ErrorClass code for a failure to run.
int run_inspect(const Config& cfg, const Options& opts);
int run_schema_diff(const Config& cfg, const Options& opts);
int run_data_compare(const Config& cfg, const Options& opts, Mode mode);
int run_metrics(const Config& cfg, const Options& opts);

}  // namespace lb::recon
