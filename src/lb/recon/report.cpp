#include "lb/recon/report.hpp"

#include <algorithm>
#include <cstdint>
#include <map>

#include "lb/format/json.hpp"

namespace lb::recon {
namespace {

std::string pad(std::string s, std::size_t width) {
  if (s.size() < width) s.append(width - s.size(), ' ');
  return s;
}

std::size_t widest(const std::vector<std::string>& v, std::size_t floor_width) {
  std::size_t w = floor_width;
  for (const auto& s : v) w = std::max(w, s.size());
  return w;
}

std::string key_list(const std::vector<std::string>& keys) {
  std::string s;
  for (const auto& k : keys) s += (s.empty() ? "" : ", ") + k;
  return s.empty() ? "(none)" : s;
}

std::string q(std::string_view s) { return "\"" + format::escape(s) + "\""; }

// A column pair's headline. Two verdicts, printed as one field only when they
// agree that nothing needs saying, because a report where every row reads
// "identical exact" trains the eye to skip it.
std::string verdict_text(const ColumnDiff& c) {
  std::string s(to_string(c.interchange));
  if (c.comparability != Comparability::exact) {
    s += " / " + std::string(to_string(c.comparability));
  }
  return s;
}

}  // namespace

std::string render_schema(const RelationSchema& schema, const std::string& endpoint_label) {
  std::vector<std::string> names, types;
  for (const auto& c : schema.columns) {
    names.push_back(c.name);
    types.push_back(c.native_type);
  }
  const std::size_t nw = widest(names, 6);
  const std::size_t tw = widest(types, 8);

  std::string out;
  out += schema.name.to_string() + "  —  " + endpoint_label + "\n";
  out += "key: " + key_list(schema.key_columns);
  if (!schema.key_source.empty()) out += " (" + schema.key_source + ")";
  out += "\n\n";
  out += "  " + pad("column", nw) + "  " + pad("type", tw) + "  null  key  collation\n";
  out += "  " + std::string(nw, '-') + "  " + std::string(tw, '-') + "  ----  ---  ---------\n";
  for (const auto& c : schema.columns) {
    out += "  " + pad(c.name, nw) + "  " + pad(c.native_type, tw) + "  " +
           (c.nullable ? "yes " : "NO  ") + "  " + (c.is_key ? "yes" : "   ") + "  " +
           c.collation + "\n";
  }
  out += "\n" + std::to_string(schema.columns.size()) + " column(s)\n";
  return out;
}

std::string render_schema_json(const RelationSchema& schema, const std::string& endpoint_label) {
  std::string out = "{\n";
  out += "  \"endpoint\": " + q(endpoint_label) + ",\n";
  out += "  \"engine\": " + q(to_string(schema.engine)) + ",\n";
  out += "  \"relation\": " + q(schema.name.to_string()) + ",\n";
  out += "  \"key_source\": " + q(schema.key_source) + ",\n";
  out += "  \"key_columns\": [";
  for (std::size_t i = 0; i < schema.key_columns.size(); ++i) {
    out += (i ? ", " : "") + q(schema.key_columns[i]);
  }
  out += "],\n  \"columns\": [\n";
  for (std::size_t i = 0; i < schema.columns.size(); ++i) {
    const auto& c = schema.columns[i];
    out += "    {\"name\": " + q(c.name) + ", \"type\": " + q(c.native_type) +
           ", \"nullable\": " + (c.nullable ? "true" : "false") +
           ", \"key\": " + (c.is_key ? "true" : "false") + ", \"collation\": " + q(c.collation) +
           ", \"position\": " + std::to_string(c.position) + "}";
    out += (i + 1 < schema.columns.size() ? ",\n" : "\n");
  }
  out += "  ]\n}\n";
  return out;
}

std::string render_diff(const SchemaDiff& diff, const std::string& left_label,
                        const std::string& right_label, bool show_all) {
  // A column is uninteresting only when it is identical, comparable and actually
  // being compared. Anything else — narrowed, excluded, dropped for being a
  // float without a tolerance — is something the reader has to know.
  const auto interesting = [](const ColumnDiff& c) {
    return c.interchange != Interchange::identical || c.excluded || !c.compared;
  };
  std::vector<const ColumnDiff*> shown;
  std::size_t hidden = 0;
  for (const auto& c : diff.columns) {
    if (show_all || interesting(c)) {
      shown.push_back(&c);
    } else {
      ++hidden;
    }
  }

  std::vector<std::string> names, lt, rt;
  for (const auto* c : shown) {
    names.push_back(c->name);
    lt.push_back(c->left ? c->left->native_type : "—");
    rt.push_back(c->right ? c->right->native_type : "—");
  }
  const std::size_t nw = widest(names, 6);
  const std::size_t lw = widest(lt, left_label.size() > 22 ? 22 : left_label.size());
  const std::size_t rw = widest(rt, right_label.size() > 22 ? 22 : right_label.size());

  std::string out;
  out += "left   " + diff.left.name.to_string() + "  —  " + left_label + "\n";
  out += "right  " + diff.right.name.to_string() + "  —  " + right_label + "\n";
  out += "key    " + key_list(diff.key_columns) + "\n\n";

  if (!shown.empty()) {
    out += "  " + pad("column", nw) + "  " + pad("left", lw) + "  " + pad("right", rw) +
           "  verdict\n";
    out += "  " + std::string(nw, '-') + "  " + std::string(lw, '-') + "  " +
           std::string(rw, '-') + "  -------\n";
  }
  for (std::size_t i = 0; i < shown.size(); ++i) {
    const auto& c = *shown[i];
    out += "  " + pad(names[i], nw) + "  " + pad(lt[i], lw) + "  " + pad(rt[i], rw) + "  " +
           verdict_text(c);
    if (c.excluded) out += "  [excluded]";
    else if (!c.compared) out += "  [not compared]";
    out += "\n";
    if (!c.note.empty()) out += "  " + std::string(nw + lw + rw + 6, ' ') + "  " + c.note + "\n";
  }
  if (hidden > 0) {
    out += "  " + std::to_string(hidden) +
           " column(s) identical and comparable, not shown (--all)\n";
  }

  out += "\n";
  for (const auto& f : diff.findings) {
    out += "[" + std::string(to_string(f.severity)) + "] " + f.title + "\n";
    if (!f.detail.empty()) out += "        " + f.detail + "\n";
    if (!f.remediation.empty()) out += "  fix:  " + f.remediation + "\n";
  }

  out += "\n" + std::to_string(diff.columns.size()) + " column(s), " +
         std::to_string(diff.compared_columns()) + " comparable";
  if (diff.blocked()) {
    out += " — BLOCKED: a data comparison cannot be planned from this pair\n";
  } else if (diff.has_differences()) {
    out += " — schemas differ\n";
  } else {
    out += " — schemas match\n";
  }
  return out;
}

std::string render_diff_json(const SchemaDiff& diff, const std::string& left_label,
                             const std::string& right_label) {
  std::string out = "{\n";
  out += "  \"left\": {\"endpoint\": " + q(left_label) + ", \"relation\": " +
         q(diff.left.name.to_string()) + ", \"engine\": " + q(to_string(diff.left.engine)) + "},\n";
  out += "  \"right\": {\"endpoint\": " + q(right_label) + ", \"relation\": " +
         q(diff.right.name.to_string()) + ", \"engine\": " + q(to_string(diff.right.engine)) +
         "},\n";
  out += "  \"key_columns\": [";
  for (std::size_t i = 0; i < diff.key_columns.size(); ++i) {
    out += (i ? ", " : "") + q(diff.key_columns[i]);
  }
  out += "],\n";
  out += "  \"blocked\": " + std::string(diff.blocked() ? "true" : "false") + ",\n";
  out += "  \"differs\": " + std::string(diff.has_differences() ? "true" : "false") + ",\n";
  out += "  \"exit_code\": " + std::to_string(exit_code_for(diff)) + ",\n";

  out += "  \"columns\": [\n";
  for (std::size_t i = 0; i < diff.columns.size(); ++i) {
    const auto& c = diff.columns[i];
    out += "    {\"name\": " + q(c.name) +
           ", \"left_type\": " + (c.left ? q(c.left->native_type) : "null") +
           ", \"right_type\": " + (c.right ? q(c.right->native_type) : "null") +
           ", \"interchange\": " + q(to_string(c.interchange)) +
           ", \"comparability\": " + q(to_string(c.comparability)) +
           ", \"key\": " + (c.is_key ? "true" : "false") +
           ", \"excluded\": " + (c.excluded ? "true" : "false") +
           ", \"compared\": " + (c.compared ? "true" : "false") + ", \"note\": " + q(c.note) + "}";
    out += (i + 1 < diff.columns.size() ? ",\n" : "\n");
  }
  out += "  ],\n  \"findings\": [\n";
  for (std::size_t i = 0; i < diff.findings.size(); ++i) {
    const auto& f = diff.findings[i];
    out += "    {\"severity\": " + q(to_string(f.severity)) + ", \"title\": " + q(f.title) +
           ", \"detail\": " + q(f.detail) + ", \"remediation\": " + q(f.remediation) + "}";
    out += (i + 1 < diff.findings.size() ? ",\n" : "\n");
  }
  out += "  ]\n}\n";
  return out;
}

}  // namespace lb::recon

// --- data comparison ---------------------------------------------------------

namespace lb::recon {
namespace {

std::string key_text(const std::vector<std::string>& key) {
  std::string s;
  for (const auto& v : key) s += (s.empty() ? "" : " | ") + v;
  return s;
}

std::string cell_text(const std::optional<std::string>& v) {
  // NULL and the empty string are different values and the report must not blur
  // them — that distinction is the whole reason the canonical form
  // length-prefixes rather than delimits.
  return v.has_value() ? ("'" + *v + "'") : "NULL";
}

}  // namespace

std::vector<ExplainedRow> explain_rows(
    const ScanPlan& plan, const std::vector<std::string>& column_names,
    const std::vector<std::vector<std::string>>& keys,
    const std::vector<std::vector<std::optional<std::string>>>& left,
    const std::vector<std::vector<std::optional<std::string>>>& right) {
  const std::size_t nk = plan.key_columns.size();
  const auto index = [nk](const std::vector<std::vector<std::optional<std::string>>>& rows) {
    std::map<std::string, std::vector<std::optional<std::string>>> by_key;
    for (const auto& r : rows) {
      std::string k;
      for (std::size_t i = 0; i < nk && i < r.size(); ++i) k += r[i].value_or("\x01") + "\x02";
      by_key[k] = r;
    }
    return by_key;
  };
  const auto li = index(left);
  const auto ri = index(right);

  std::vector<ExplainedRow> out;
  for (const auto& key : keys) {
    std::string k;
    for (const auto& v : key) k += v + "\x02";
    const auto l = li.find(k);
    const auto r = ri.find(k);
    if (l == li.end() || r == ri.end()) continue;
    ExplainedRow row;
    row.key = key;
    for (std::size_t c = 0; c < column_names.size(); ++c) {
      const std::size_t at = nk + c;
      const auto lv = at < l->second.size() ? l->second[at] : std::optional<std::string>{};
      const auto rv = at < r->second.size() ? r->second[at] : std::optional<std::string>{};
      if (lv != rv) row.cells.push_back({column_names[c], lv, rv});
    }
    if (!row.cells.empty()) out.push_back(std::move(row));
  }
  return out;
}

std::string render_compare(const CompareStats& stats, const SchemaDiff& diff,
                           const std::string& left_label, const std::string& right_label,
                           bool rows_mode, const std::vector<std::string>& compared_columns,
                           const std::vector<ExplainedRow>& explained, RecheckResult recheck) {
  std::string out;
  out += "left   " + diff.left.name.to_string() + "  —  " + left_label + "\n";
  out += "right  " + diff.right.name.to_string() + "  —  " + right_label + "\n";
  out += "key    " + key_list(diff.key_columns);
  // Where the key came from is as material as where the types did: a file has no
  // key concept, so it took the other side's, and a reader who does not know
  // that cannot judge what was joined on.
  if (diff.left.key_source == "adopted" || diff.right.key_source == "adopted") {
    out += "  (adopted — " +
           std::string(diff.left.key_source == "adopted" ? "the left" : "the right") +
           " endpoint declares no key of its own)";
  } else if (!diff.left.key_source.empty()) {
    out += "  (" + diff.left.key_source + ")";
  }
  out += "\n";
  if (!diff.types_adopted_from.empty()) {
    out += "types  adopted from the " + diff.types_adopted_from +
           " side; the other endpoint declares none of its own\n";
  }
  if (rows_mode) {
    std::string cols;
    for (const auto& c : compared_columns) cols += (cols.empty() ? "" : ", ") + c;
    out += "cols   " + (cols.empty() ? std::string("(none)") : cols) + "\n";
    // Silence about what was left out reads as "everything was checked".
    std::string skipped;
    for (const auto& c : diff.columns) {
      if (c.compared || c.is_key) continue;
      skipped += (skipped.empty() ? "" : ", ") + c.name +
                 (c.excluded ? " (excluded)" : " (" + std::string(to_string(c.comparability)) + ")");
    }
    if (!skipped.empty()) out += "skipped " + skipped + "\n";
  }
  out += "\n";

  const auto line = [&](const char* label, std::uint64_t n) {
    out += "  " + pad(label, 22) + std::to_string(n) + "\n";
  };
  line("rows left", stats.left_rows);
  line("rows right", stats.right_rows);
  line("only in left", stats.only_left);
  line("only in right", stats.only_right);
  if (rows_mode) {
    line("matched, identical", stats.matched_identical);
    line("matched, differing", stats.matched_differing);
  } else {
    line("keys in both", stats.matched_identical);
  }
  if (!stats.duplicates_expected) {
    if (stats.duplicate_left > 0) line("duplicate keys left", stats.duplicate_left);
    if (stats.duplicate_right > 0) line("duplicate keys right", stats.duplicate_right);
  } else if (stats.duplicate_left > 0 || stats.duplicate_right > 0) {
    // Worth stating, because it is what a multiset comparison is for — but as an
    // observation, not a finding.
    line("repeated rows left", stats.duplicate_left);
    line("repeated rows right", stats.duplicate_right);
  }

  const auto sample_block = [&](const char* title, const std::vector<KeyTuple>& keys,
                                std::uint64_t total) {
    if (keys.empty()) return;
    out += "\n" + std::string(title) + " (" + std::to_string(keys.size()) + " of " +
           std::to_string(total) + " shown):\n";
    for (const auto& k : keys) out += "  " + key_text(k) + "\n";
  };
  sample_block("keys only in left", stats.sample_only_left, stats.only_left);
  sample_block("keys only in right", stats.sample_only_right, stats.only_right);
  if (rows_mode) {
    sample_block("keys whose rows differ", stats.sample_differing, stats.matched_differing);
  }

  if (!explained.empty()) {
    out += "\ndiffering values:\n";
    for (const auto& row : explained) {
      out += "  key " + key_text(row.key) + "\n";
      for (const auto& c : row.cells) {
        out += "    " + pad(c.column, 20) + "left " + cell_text(c.left) + "  right " +
               cell_text(c.right) + "\n";
      }
    }
  }

  if (recheck.has_value()) {
    const auto n = recheck->rechecked;
    const auto still = recheck->still_differing;
    // The qualifier is on the HEADER, not on the resolved line, so it appears
    // whichever way the second look came out. An operator reading "1 still
    // differing" needs to know what kind of check produced it just as much as one
    // reading "1 resolved" does — and when nothing resolves there is no other
    // line to hang it on.
    out += std::string("\nsecond look (") +
           (recheck->watermark_confirmed
                ? "the destination reached the source position observed at scan start"
                : "timed, NOT a watermark wait — use --on-lag recheck for that") +
           "): " + std::to_string(n) + " key(s) re-read\n";
    if (still < n) {
      // The distinction the whole watermark wait exists for. A destination that
      // was merely behind and one that is wrong produce the same first pass; only
      // having watched the watermark cover the scan-start position tells them
      // apart, and claiming otherwise on a timer is how a tool earns being muted.
      out += "  " + std::to_string(n - still) +
             (recheck->watermark_confirmed
                  ? " resolved — transient (replication lag)\n"
                  : " resolved between the two reads, which does not say why\n");
    }
    if (still > 0) {
      out += "  " + std::to_string(still) +
             (recheck->watermark_confirmed
                  ? " still differing after the destination caught up — drift\n"
                  : " still differing\n");
    }
  }

  out += "\n";
  if (stats.identical()) {
    out += rows_mode ? "the two sides hold the same rows\n" : "the two sides hold the same keys\n";
  } else {
    out += std::to_string(stats.differences()) + " difference(s)\n";
  }
  return out;
}

std::string render_compare_json(const CompareStats& stats, const SchemaDiff& diff,
                                const std::string& left_label, const std::string& right_label,
                                bool rows_mode,
                                const std::vector<std::string>& compared_columns,
                                const std::vector<ExplainedRow>& explained,
                                RecheckResult recheck) {
  const auto keys_json = [](const std::vector<KeyTuple>& keys) {
    std::string s = "[";
    for (std::size_t i = 0; i < keys.size(); ++i) {
      s += (i ? ", " : "") + std::string("[");
      for (std::size_t j = 0; j < keys[i].size(); ++j) s += (j ? ", " : "") + q(keys[i][j]);
      s += "]";
    }
    return s + "]";
  };

  std::string out = "{\n";
  out += "  \"mode\": " + q(rows_mode ? "rows" : "keys") + ",\n";
  out += "  \"left\": {\"endpoint\": " + q(left_label) + ", \"relation\": " +
         q(diff.left.name.to_string()) + "},\n";
  out += "  \"right\": {\"endpoint\": " + q(right_label) + ", \"relation\": " +
         q(diff.right.name.to_string()) + "},\n";
  out += "  \"compared_columns\": [";
  for (std::size_t i = 0; i < compared_columns.size(); ++i) {
    out += (i ? ", " : "") + q(compared_columns[i]);
  }
  out += "],\n";
  out += "  \"rows_left\": " + std::to_string(stats.left_rows) + ",\n";
  out += "  \"rows_right\": " + std::to_string(stats.right_rows) + ",\n";
  out += "  \"only_left\": " + std::to_string(stats.only_left) + ",\n";
  out += "  \"only_right\": " + std::to_string(stats.only_right) + ",\n";
  out += "  \"matched_identical\": " + std::to_string(stats.matched_identical) + ",\n";
  out += "  \"matched_differing\": " + std::to_string(stats.matched_differing) + ",\n";
  out += "  \"duplicate_left\": " + std::to_string(stats.duplicate_left) + ",\n";
  out += "  \"duplicate_right\": " + std::to_string(stats.duplicate_right) + ",\n";
  out += "  \"identical\": " + std::string(stats.identical() ? "true" : "false") + ",\n";
  out += "  \"sample_only_left\": " + keys_json(stats.sample_only_left) + ",\n";
  out += "  \"sample_only_right\": " + keys_json(stats.sample_only_right) + ",\n";
  out += "  \"sample_differing\": " + keys_json(stats.sample_differing) + ",\n";
  if (recheck.has_value()) {
    // `watermark_confirmed` is in the payload because it changes what the other two
    // numbers mean, and a consumer that alerts on `still_differing` needs to know
    // whether "resolved" was a proof or a timer.
    out += "  \"recheck\": {\"rechecked\": " + std::to_string(recheck->rechecked) +
           ", \"still_differing\": " + std::to_string(recheck->still_differing) +
           ", \"watermark_confirmed\": " +
           (recheck->watermark_confirmed ? "true" : "false") + "},\n";
  }
  out += "  \"explained\": [\n";
  for (std::size_t i = 0; i < explained.size(); ++i) {
    out += "    {\"key\": [";
    for (std::size_t j = 0; j < explained[i].key.size(); ++j) {
      out += (j ? ", " : "") + q(explained[i].key[j]);
    }
    out += "], \"cells\": [";
    for (std::size_t j = 0; j < explained[i].cells.size(); ++j) {
      const auto& c = explained[i].cells[j];
      out += (j ? ", " : "") + std::string("{\"column\": ") + q(c.column) + ", \"left\": " +
             (c.left ? q(*c.left) : "null") + ", \"right\": " + (c.right ? q(*c.right) : "null") +
             "}";
    }
    out += "]}";
    out += (i + 1 < explained.size() ? ",\n" : "\n");
  }
  out += "  ]\n}\n";
  return out;
}

}  // namespace lb::recon

// --- metrics -----------------------------------------------------------------

namespace lb::recon {

std::string render_metrics(const std::vector<MetricResult>& results, const SchemaDiff& diff,
                           const std::string& left_label, const std::string& right_label) {
  std::vector<std::string> names;
  for (const auto& r : results) names.push_back(r.name);
  const std::size_t nw = widest(names, 8);

  std::string out;
  out += "left   " + diff.left.name.to_string() + "  —  " + left_label + "\n";
  out += "right  " + diff.right.name.to_string() + "  —  " + right_label + "\n\n";
  out += "  " + pad("metric", nw) + "  " + pad("left", 22) + "  " + pad("right", 22) + "  result\n";
  out += "  " + std::string(nw, '-') + "  " + std::string(22, '-') + "  " + std::string(22, '-') +
         "  ------\n";

  std::size_t disagreed = 0, failed = 0;
  for (const auto& r : results) {
    const std::string l = r.left.has_value() ? *r.left : (r.ran ? "NULL" : "—");
    const std::string rv = r.right.has_value() ? *r.right : (r.ran ? "NULL" : "—");
    const char* verdict = !r.ran ? "ERROR" : (r.agreed ? "ok" : "DIFFERS");
    out += "  " + pad(r.name, nw) + "  " + pad(l, 22) + "  " + pad(rv, 22) + "  " + verdict + "\n";
    if (!r.ran) {
      ++failed;
      out += "  " + std::string(nw, ' ') + "  " + r.detail + "\n";
    } else if (!r.agreed) {
      ++disagreed;
      if (!r.detail.empty() && r.left_rows + r.right_rows > 2) {
        out += "  " + std::string(nw, ' ') + "  " + r.detail + "\n";
      }
      for (const auto& [lrow, rrow] : r.differing_rows) {
        out += "  " + std::string(nw, ' ') + "    " +
               (lrow.empty() ? "right only: " + rrow : "left only:  " + lrow) + "\n";
      }
    }
  }

  out += "\n" + std::to_string(results.size()) + " metric(s), " + std::to_string(disagreed) +
         " differing";
  if (failed > 0) out += ", " + std::to_string(failed) + " could not run";
  out += "\n";
  return out;
}

std::string render_metrics_json(const std::vector<MetricResult>& results, const SchemaDiff& diff,
                                const std::string& left_label, const std::string& right_label) {
  std::string out = "{\n";
  out += "  \"left\": {\"endpoint\": " + q(left_label) + ", \"relation\": " +
         q(diff.left.name.to_string()) + "},\n";
  out += "  \"right\": {\"endpoint\": " + q(right_label) + ", \"relation\": " +
         q(diff.right.name.to_string()) + "},\n";
  out += "  \"metrics\": [\n";
  for (std::size_t i = 0; i < results.size(); ++i) {
    const auto& r = results[i];
    out += "    {\"name\": " + q(r.name) + ", \"ran\": " + (r.ran ? "true" : "false") +
           ", \"agreed\": " + (r.agreed ? "true" : "false") +
           ", \"left\": " + (r.left ? q(*r.left) : "null") +
           ", \"right\": " + (r.right ? q(*r.right) : "null") + ", \"detail\": " + q(r.detail) +
           "}";
    out += (i + 1 < results.size() ? ",\n" : "\n");
  }
  out += "  ]\n}\n";
  return out;
}

}  // namespace lb::recon

// --- repair SQL --------------------------------------------------------------

namespace lb::recon {
namespace {

std::string sql_lit(const std::optional<std::string>& v) {
  if (!v.has_value()) return "NULL";
  std::string out = "'";
  for (const char c : *v) {
    if (c == '\'') out.push_back('\'');
    out.push_back(c);
  }
  return out + "'";
}

std::string key_predicate(const SchemaDiff& diff, const std::vector<std::string>& key) {
  std::string s;
  for (std::size_t i = 0; i < diff.key_columns.size() && i < key.size(); ++i) {
    s += (s.empty() ? "" : " AND ") + diff.key_columns[i] + " = " + sql_lit(key[i]);
  }
  return s;
}

}  // namespace

std::string render_repair_sql(const SchemaDiff& diff,
                              const std::vector<std::vector<std::string>>& only_left,
                              const std::vector<std::vector<std::string>>& only_right,
                              const std::vector<ExplainedRow>& differing,
                              const std::vector<std::string>& compared_columns,
                              std::size_t total_only_left, std::size_t total_only_right,
                              std::size_t total_differing) {
  (void)compared_columns;
  const std::string target = diff.right.name.to_string();

  std::string out;
  out += "-- Repair statements for " + target + ", against " + diff.left.name.to_string() + ".\n";
  out += "-- NOTHING HAS BEEN APPLIED. Read every line before running any of it.\n";
  out += "--\n";
  out += "-- These are generated from the same canonical rendering that decided the two\n";
  out += "-- sides differ. If that rendering is wrong, these statements are wrong in\n";
  out += "-- exactly the same way and will destroy correct data — which is why recon\n";
  out += "-- prints them and never runs them.\n";
  out += "--\n";
  out += "-- Rows only in the left are NOT emitted as INSERTs: recon reads the digest,\n";
  out += "-- not the row, so it does not have the values to insert. Re-replicate or\n";
  out += "-- re-snapshot those keys instead.\n";

  if (diff.key_columns.empty()) {
    out += "\n-- No key: there is nothing to address a row by, so no repair can be written.\n";
    return out;
  }

  if (!only_right.empty()) {
    out += "\n-- Present at the destination and not at the source (" +
           std::to_string(total_only_right) + " total, " + std::to_string(only_right.size()) +
           " shown).\n";
    for (const auto& k : only_right) {
      out += "DELETE FROM " + target + " WHERE " + key_predicate(diff, k) + ";\n";
    }
  }

  if (!differing.empty()) {
    out += "\n-- Rows present on both sides whose values differ (" +
           std::to_string(total_differing) + " total, " + std::to_string(differing.size()) +
           " shown). The values are the LEFT side's, canonically rendered — check the\n";
    out += "-- rendering against the destination's own types before running these.\n";
    for (const auto& row : differing) {
      std::string sets;
      for (const auto& c : row.cells) {
        sets += (sets.empty() ? "" : ", ") + c.column + " = " + sql_lit(c.left);
      }
      if (sets.empty()) continue;
      out += "UPDATE " + target + " SET " + sets + " WHERE " + key_predicate(diff, row.key) + ";\n";
    }
  }

  if (!only_left.empty()) {
    out += "\n-- Missing at the destination (" + std::to_string(total_only_left) +
           " total, " + std::to_string(only_left.size()) + " shown). No INSERT is written for\n";
    out += "-- these; the keys are listed so they can be re-replicated.\n";
    for (const auto& k : only_left) {
      out += "--   " + key_predicate(diff, k) + "\n";
    }
  }

  if (only_right.empty() && differing.empty() && only_left.empty()) {
    out += "\n-- Nothing to repair.\n";
  }
  return out;
}

}  // namespace lb::recon
