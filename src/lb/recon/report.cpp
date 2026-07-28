#include "lb/recon/report.hpp"

#include <algorithm>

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
                        const std::string& right_label) {
  std::vector<std::string> names, lt, rt;
  for (const auto& c : diff.columns) {
    names.push_back(c.name);
    lt.push_back(c.left ? c.left->native_type : "—");
    rt.push_back(c.right ? c.right->native_type : "—");
  }
  const std::size_t nw = widest(names, 6);
  const std::size_t lw = widest(lt, left_label.size() > 22 ? 22 : left_label.size());
  const std::size_t rw = widest(rt, right_label.size() > 22 ? 22 : right_label.size());

  std::string out;
  out += "left   " + diff.left.name.to_string() + "  —  " + left_label + "\n";
  out += "right  " + diff.right.name.to_string() + "  —  " + right_label + "\n";
  out += "key    " + key_list(diff.key_columns) + "\n\n";

  out += "  " + pad("column", nw) + "  " + pad("left", lw) + "  " + pad("right", rw) +
         "  verdict\n";
  out += "  " + std::string(nw, '-') + "  " + std::string(lw, '-') + "  " + std::string(rw, '-') +
         "  -------\n";
  for (std::size_t i = 0; i < diff.columns.size(); ++i) {
    const auto& c = diff.columns[i];
    out += "  " + pad(names[i], nw) + "  " + pad(lt[i], lw) + "  " + pad(rt[i], rw) + "  " +
           verdict_text(c);
    if (c.excluded) out += "  [excluded]";
    else if (!c.compared) out += "  [not compared]";
    out += "\n";
    if (!c.note.empty()) out += "  " + std::string(nw + lw + rw + 6, ' ') + "  " + c.note + "\n";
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
