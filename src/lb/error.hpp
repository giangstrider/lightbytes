#pragma once

#include <string>
#include <string_view>

namespace lb {

// The error taxonomy (DESIGN.md §12). Every failure in the system maps to one
// class; the class drives log structure, metric labels, and process exit codes.
// Values are stable — they are part of the operational contract (scripts match
// on exit codes), so append only, never renumber.
enum class ErrorClass : int {
  ok = 0,

  config = 10,               // config file missing/unparsable/semantically invalid
  source_connectivity = 11,  // cannot reach/authenticate to the source Postgres
  source_privilege = 12,     // missing REPLICATION role, wal_level, publication, replica identity
  slot = 13,                 // slot missing, invalidated (wal_status=lost), or in use
  decode = 14,               // malformed pgoutput frame / protocol violation
  schema_drift = 15,         // destructive DDL detected; table paused pending remediation
  sink_connectivity = 16,    // cannot reach/authenticate to a sink
  sink_apply = 17,           // sink rejected a batch (constraint, type, MERGE conflict)
  data_quality = 18,         // value cannot map losslessly and policy forbids fallback
  resource = 19,             // memory budget / spill cap / disk exhausted
  internal = 20,             // invariant violation — always a LightBytes bug

  // Reconciliation (DESIGN §17.9). These two are deliberately distinct: "found
  // differences" and "could not tell you" are different alerts, and a monitoring
  // script that cannot separate them will treat the second as the first exactly
  // once.
  recon_mismatch = 21,       // the comparison ran and the two sides differ
  recon_incomparable = 22,   // it could not run: keys disagree, or a column is not comparable

  // Control plane (DESIGN §18). Distinct from sink_connectivity because the
  // remedy is completely different: nothing is wrong with the pipeline, there
  // is simply no `lightbytes serve` listening.
  control_unreachable = 23,
};

constexpr std::string_view to_string(ErrorClass c) {
  switch (c) {
    case ErrorClass::ok: return "ok";
    case ErrorClass::config: return "config";
    case ErrorClass::source_connectivity: return "source_connectivity";
    case ErrorClass::source_privilege: return "source_privilege";
    case ErrorClass::slot: return "slot";
    case ErrorClass::decode: return "decode";
    case ErrorClass::schema_drift: return "schema_drift";
    case ErrorClass::sink_connectivity: return "sink_connectivity";
    case ErrorClass::sink_apply: return "sink_apply";
    case ErrorClass::data_quality: return "data_quality";
    case ErrorClass::resource: return "resource";
    case ErrorClass::internal: return "internal";
    case ErrorClass::recon_mismatch: return "recon_mismatch";
    case ErrorClass::recon_incomparable: return "recon_incomparable";
    case ErrorClass::control_unreachable: return "control_unreachable";
  }
  return "unknown";
}

constexpr int exit_code(ErrorClass c) { return static_cast<int>(c); }

struct Error {
  ErrorClass cls = ErrorClass::internal;
  std::string message;
};

}  // namespace lb
