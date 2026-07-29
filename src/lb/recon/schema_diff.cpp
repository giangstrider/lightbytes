#include "lb/recon/schema_diff.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>

namespace lb::recon {
namespace {

std::string fold(std::string_view s, bool case_sensitive) {
  std::string out(s);
  if (!case_sensitive) {
    for (char& c : out) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return out;
}

bool contains(const std::vector<std::string>& list, std::string_view name, bool cs) {
  const std::string key = fold(name, cs);
  return std::any_of(list.begin(), list.end(),
                     [&](const std::string& e) { return fold(e, cs) == key; });
}

// The charset a column's bytes are in, where the catalog actually says.
//
// Only MySQL does: it names collations `<charset>_<something>`, and the charset
// is a per-column property that changes the stored bytes. A Postgres collation
// name is a locale (`en_US.utf8`, `C`) and says nothing about encoding — that is
// a database-wide property — so reading a charset out of it is meaningless, and
// splitting `en_US.utf8` on its underscore yields "en", which is what made this
// misfire on the first run.
std::string_view mysql_charset(EndpointKind engine, std::string_view collation) {
  if (engine != EndpointKind::mysql || collation.empty()) return {};
  const auto us = collation.find('_');
  return us == std::string_view::npos ? collation : collation.substr(0, us);
}

// Charsets whose bytes are UTF-8 bytes, or are not text at all. Anything else on
// one side of a cross-engine pair orders differently from the other side even
// after byte ordering is forced, because the bytes themselves differ.
bool utf8_compatible(std::string_view charset) {
  return charset == "utf8" || charset == "utf8mb4" || charset == "utf8mb3" ||
         charset == "ascii" || charset == "binary";
}

// Whether recon can make this endpoint order a text column by bytes.
//
// Not the same question as "is the declared collation byte-ordering". The scan
// forces it — `COLLATE "C"` on Postgres, `COLLATE utf8mb4_bin` on MySQL,
// natively on ClickHouse — so what the column declares is irrelevant. What is
// NOT fixable is two sides whose bytes are different bytes, which is the charset
// check below.
bool can_force_byte_order(EndpointKind kind) {
  switch (kind) {
    case EndpointKind::postgres:
    case EndpointKind::mysql:
    case EndpointKind::clickhouse:
    case EndpointKind::csv:
    case EndpointKind::parquet:
    // Iceberg is read through the same local scan as every other file endpoint —
    // values come back as text and the sort happens here — so byte order is
    // forced by construction. Missing from this switch since phase G, which
    // `-Wall` reported and a `grep -E "error"` threw away; the fallthrough
    // answered `false` and declared a perfectly comparable text key
    // incomparable.
    case EndpointKind::iceberg:
    case EndpointKind::duckdb: return true;
    case EndpointKind::snowflake:
    case EndpointKind::bigquery:
    case EndpointKind::databricks:
    case EndpointKind::s3: return false;  // unverified; refused rather than assumed
  }
  return false;
}

const ColumnInfo* find_col(const RelationSchema& s, std::string_view name, bool cs) {
  const std::string key = fold(name, cs);
  for (const auto& c : s.columns) {
    if (fold(c.name, cs) == key) return &c;
  }
  return nullptr;
}

}  // namespace

std::string_view to_string(Severity s) {
  switch (s) {
    case Severity::ok: return "OK";
    case Severity::note: return "NOTE";
    case Severity::warning: return "WARNING";
    case Severity::blocker: return "BLOCKER";
  }
  return "?";
}

const ColumnInfo* RelationSchema::find(std::string_view column, bool case_sensitive) const {
  return find_col(*this, column, case_sensitive);
}

Severity SchemaDiff::worst() const {
  Severity w = Severity::ok;
  for (const auto& f : findings) w = std::max(w, f.severity);
  return w;
}

bool SchemaDiff::has_differences() const {
  return std::any_of(columns.begin(), columns.end(), [](const ColumnDiff& c) {
    return c.interchange != Interchange::identical;
  });
}

bool SchemaDiff::blocked() const { return worst() == Severity::blocker; }

std::size_t SchemaDiff::compared_columns() const {
  return static_cast<std::size_t>(
      std::count_if(columns.begin(), columns.end(), [](const ColumnDiff& c) { return c.compared; }));
}

bool adopt_key(const RelationSchema& from, RelationSchema& into, bool cs) {
  if (!into.key_columns.empty() || from.key_columns.empty()) return false;
  // Only if the file actually has those columns; otherwise the key is a fiction
  // and the comparison would fail later with a worse message.
  for (const auto& k : from.key_columns) {
    if (find_col(into, k, cs) == nullptr) return false;
  }
  into.key_columns = from.key_columns;
  into.key_source = "adopted";
  for (auto& c : into.columns) c.is_key = contains(into.key_columns, c.name, cs);
  return true;
}

bool adopt_types(const RelationSchema& from, RelationSchema& into, bool cs) {
  bool adopted = false;
  for (auto& c : into.columns) {
    const ColumnInfo* src = find_col(from, c.name, cs);
    if (src == nullptr) continue;
    c.logical = src->logical;
    c.native_type = src->native_type;
    c.nullable = src->nullable;
    adopted = true;
  }
  if (into.key_columns.empty() && !from.key_columns.empty()) {
    into.key_columns = from.key_columns;
    into.key_source = "adopted";
    for (auto& c : into.columns) {
      c.is_key = contains(into.key_columns, c.name, cs);
    }
    adopted = true;
  }
  return adopted;
}

SchemaDiff diff_schemas(RelationSchema left, RelationSchema right, const DiffOptions& opts) {
  SchemaDiff d;
  d.left = std::move(left);
  d.right = std::move(right);
  const bool cs = opts.case_sensitive;

  // ---- columns -------------------------------------------------------------
  for (const auto& lc : d.left.columns) {
    ColumnDiff cd;
    cd.name = lc.name;
    cd.left = lc;
    cd.excluded = contains(opts.exclude_columns, lc.name, cs);
    const ColumnInfo* rc = find_col(d.right, lc.name, cs);
    if (rc == nullptr) {
      cd.interchange = Interchange::missing_right;
      cd.comparability = Comparability::not_comparable;
      cd.compared = false;
      d.columns.push_back(std::move(cd));
      continue;
    }
    cd.right = *rc;
    const TypeRef l{d.left.engine, lc.logical, lc.native_type};
    const TypeRef r{d.right.engine, rc->logical, rc->native_type};
    const TypeVerdict v = classify(l, r);
    cd.interchange = v.interchange;
    cd.comparability = v.comparability;
    cd.note = v.note;
    if (opts.json_as_text && lc.logical.kind == LogicalKind::json &&
        rc->logical.kind == LogicalKind::json) {
      cd.comparability = Comparability::exact;
      cd.note = "--json-mode text: compared as raw text, which assumes a stable writer";
    }
    cd.compared = !cd.excluded && cd.comparability != Comparability::not_comparable &&
                  (cd.comparability != Comparability::approximate || opts.have_float_tolerance);
    d.columns.push_back(std::move(cd));
  }
  for (const auto& rc : d.right.columns) {
    if (find_col(d.left, rc.name, cs) != nullptr) continue;
    ColumnDiff cd;
    cd.name = rc.name;
    cd.right = rc;
    cd.interchange = Interchange::missing_left;
    cd.comparability = Comparability::not_comparable;
    cd.excluded = contains(opts.exclude_columns, rc.name, cs);
    cd.compared = false;
    d.columns.push_back(std::move(cd));
  }

  // ---- keys ----------------------------------------------------------------
  if (!opts.key_override.empty()) {
    d.key_columns = opts.key_override;
    for (const auto& k : opts.key_override) {
      const bool on_left = find_col(d.left, k, cs) != nullptr;
      const bool on_right = find_col(d.right, k, cs) != nullptr;
      if (!on_left || !on_right) {
        d.findings.push_back(
            {Severity::blocker, "configured key column '" + k + "' does not exist",
             std::string("missing on the ") + (on_left ? "right" : "left") + " side",
             "correct `[[recon.table]] key` for " + d.left.name.to_string()});
      }
    }
  } else if (d.left.key_columns.empty() && d.right.key_columns.empty()) {
    d.findings.push_back({Severity::blocker, "neither side declares a key",
                          "there is nothing to join the two relations on",
                          "set `[[recon.table]] key = [\"…\"]`, or compare as multisets with "
                          "--keyless once that lands"});
  } else if (d.left.key_columns.empty() || d.right.key_columns.empty()) {
    const bool left_missing = d.left.key_columns.empty();
    const auto& present = left_missing ? d.right : d.left;
    d.findings.push_back(
        {Severity::blocker,
         std::string("the ") + (left_missing ? "left" : "right") + " side declares no key",
         (left_missing ? d.right : d.left).name.to_string() + " has " + present.key_source + " (" +
             [&] {
               std::string s;
               for (const auto& k : present.key_columns) s += (s.empty() ? "" : ", ") + k;
               return s;
             }() +
             "); the other side declares none",
         "set `[[recon.table]] key = [\"…\"]` — a warehouse table frequently has no "
         "declared primary key at all"});
    d.key_columns = present.key_columns;
  } else if (d.left.key_columns.empty() && d.right.key_columns.empty()) {
    // Unreachable: the branch above covers it. Kept explicit so a future edit
    // cannot fall through to the comparison below with two empty lists.
  } else {
    std::vector<std::string> lk, rk;
    for (const auto& k : d.left.key_columns) lk.push_back(fold(k, cs));
    for (const auto& k : d.right.key_columns) rk.push_back(fold(k, cs));
    if (lk != rk) {
      d.findings.push_back(
          {Severity::blocker, "the two sides declare different keys",
           "left " + d.left.key_source + ": " +
               [&] {
                 std::string s;
                 for (const auto& k : d.left.key_columns) s += (s.empty() ? "" : ", ") + k;
                 return s;
               }() +
               " · right " + d.right.key_source + ": " +
               [&] {
                 std::string s;
                 for (const auto& k : d.right.key_columns) s += (s.empty() ? "" : ", ") + k;
                 return s;
               }(),
           "set `[[recon.table]] key = [\"…\"]` to name the key both sides should be "
           "joined on"});
    }
    d.key_columns = d.left.key_columns;
  }

  for (auto& c : d.columns) {
    c.is_key = contains(d.key_columns, c.name, cs);
  }

  // ---- key ordering (§17.5) ------------------------------------------------
  //
  // A merge join whose comparator disagrees with either engine's ORDER BY walks
  // past matching rows and reports every one of them as missing on BOTH sides —
  // a total false positive with no error anywhere. So the scan forces byte
  // ordering rather than trusting what a column declares, and the two things
  // that cannot be forced are findings.
  for (const auto& c : d.columns) {
    if (!c.is_key || !c.left || !c.right) continue;
    const bool textual = c.left->logical.kind == LogicalKind::string ||
                         c.right->logical.kind == LogicalKind::string;
    if (!textual) continue;

    if (!can_force_byte_order(d.left.engine) || !can_force_byte_order(d.right.engine)) {
      d.findings.push_back(
          {Severity::blocker, "text key '" + c.name + "' cannot be ordered by bytes",
           std::string("an endpoint in this pair (") +
               std::string(to_string(can_force_byte_order(d.left.engine) ? d.right.engine
                                                                         : d.left.engine)) +
               ") has no verified byte-ordering collation, and a merge join whose "
               "comparator disagrees with the engine's ORDER BY reports every row as "
               "missing on both sides",
           "use an integer key, or exclude this pair until the endpoint's ordering is "
           "verified"});
      continue;
    }

    const auto lcs = mysql_charset(d.left.engine, c.left->collation);
    const auto rcs = mysql_charset(d.right.engine, c.right->collation);
    // Both MySQL: the catalog states both charsets, so they can be compared.
    // One MySQL: the other side is UTF-8 in practice (Postgres and ClickHouse
    // both are), so a non-UTF-8 MySQL charset is the detectable half of the same
    // hazard. Neither: nothing here can be established, and claiming otherwise
    // would be worse than the note.
    const bool both = !lcs.empty() && !rcs.empty();
    const bool mismatch = both ? lcs != rcs
                              : (!lcs.empty() && !utf8_compatible(lcs)) ||
                                    (!rcs.empty() && !utf8_compatible(rcs));
    if (mismatch) {
      d.findings.push_back(
          {Severity::warning, "text key '" + c.name + "' has different charsets",
           "left " + (c.left->collation.empty() ? "(engine default)" : c.left->collation) +
               " · right " +
               (c.right->collation.empty() ? "(engine default)" : c.right->collation) +
               "; byte ordering is forced on both sides, but two charsets hold the same "
               "characters as different bytes, so the two scans still order differently",
           "align the charsets, or key on a column that is not text"});
    } else {
      d.findings.push_back(
          {Severity::note, "text key '" + c.name + "' will be ordered by bytes",
           "the declared collation is overridden on both sides so the two scans and the "
           "merge join agree on order",
           ""});
    }
  }

  // ---- per-column findings -------------------------------------------------
  for (const auto& c : d.columns) {
    if (c.excluded) continue;

    if (c.interchange == Interchange::missing_right) {
      d.findings.push_back({Severity::warning, "column '" + c.name + "' is missing on the right",
                            "the source has it and the destination does not, so its values are "
                            "not being replicated at all",
                            "add it to the destination, or list it in "
                            "`[[recon.table]] exclude_columns`"});
      continue;
    }
    if (c.interchange == Interchange::missing_left) {
      d.findings.push_back({Severity::note, "column '" + c.name + "' exists only on the right",
                            "usually destination bookkeeping; not compared", ""});
      continue;
    }
    if (c.interchange == Interchange::incompatible) {
      d.findings.push_back({Severity::blocker, "column '" + c.name + "' has incompatible types",
                            c.left->native_type + " -> " + c.right->native_type +
                                (c.note.empty() ? "" : " — " + c.note),
                            "fix the destination type, or exclude the column"});
    } else if (c.interchange == Interchange::approximating) {
      d.findings.push_back(
          {Severity::warning, "column '" + c.name + "' is silently approximated",
           c.left->native_type + " -> " + c.right->native_type +
               (c.note.empty() ? "" : " — " + c.note),
           "use an exact destination type; every value is accepted, so nothing will "
           "ever error"});
    } else if (c.interchange == Interchange::narrowing) {
      d.findings.push_back({Severity::warning, "column '" + c.name + "' narrows",
                            c.left->native_type + " -> " + c.right->native_type +
                                (c.note.empty() ? "" : " — " + c.note),
                            "widen the destination type"});
    }

    if (c.comparability == Comparability::not_comparable) {
      d.findings.push_back(
          {c.is_key ? Severity::blocker : Severity::warning,
           "column '" + c.name + "' cannot be compared",
           c.note.empty() ? "no canonical text rendering both sides can be held to" : c.note,
           c.is_key ? "a key column must be comparable; key on something else"
                    : "list it in `[[recon.table]] exclude_columns` to say so deliberately"});
    } else if (c.comparability == Comparability::approximate && !opts.have_float_tolerance) {
      d.findings.push_back(
          {Severity::warning, "column '" + c.name + "' is floating point and has no tolerance",
           "it is left out of the comparison: comparing floats exactly across two engines "
           "reports drift on a healthy pipeline",
           "set `[[recon.table]] float_tolerance`, or exclude the column"});
    }

    if (c.left && c.right && c.left->nullable && !c.right->nullable) {
      d.findings.push_back({Severity::warning, "column '" + c.name + "' tightens nullability",
                            "the source allows NULL and the destination does not",
                            "make the destination column nullable, or guarantee the source "
                            "never emits NULL"});
    }
  }

  if (opts.adopted_from_left || opts.adopted_from_right) {
    d.types_adopted_from = opts.adopted_from_left ? "left" : "right";
    d.findings.push_back(
        {Severity::note,
         std::string("column types adopted from the ") +
             (opts.adopted_from_left ? "left" : "right") + " side",
         "the other endpoint declares no types of its own — a CSV has none — so its "
         "values are rendered through this schema. Nothing was inferred from the data",
         ""});
  }

  if (d.compared_columns() == 0) {
    d.findings.push_back({Severity::blocker, "no columns can be compared",
                          "every column is excluded, missing, or not comparable", ""});
  }

  return d;
}

int exit_code_for(const SchemaDiff& diff) {
  if (diff.blocked()) return exit_code(ErrorClass::recon_incomparable);
  if (diff.has_differences()) return exit_code(ErrorClass::recon_mismatch);
  return 0;
}

}  // namespace lb::recon
