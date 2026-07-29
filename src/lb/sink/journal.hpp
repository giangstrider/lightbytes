#pragma once

#include <string>
#include <vector>

#include "lb/batch.hpp"
#include "lb/relation.hpp"

namespace lb::sink {

// The change-journal file format shared by every file-staged sink.
//
// A journal row is a change, not a current value: it carries the operation, the
// position it committed at, and the unchanged-mask, so a reader can reconstruct
// the table at any watermark. S3 publishes these directly; Snowflake, BigQuery and
// Databricks stage them and then MERGE from them. One encoder, so the file a
// reader gets is the same shape whoever wrote it.

// Metadata columns appended after the source's own, in this order.
inline constexpr const char* kMetaOp = "_LB_OP";
inline constexpr const char* kMetaLsn = "_LB_LSN";
inline constexpr const char* kMetaTxnSeq = "_LB_TXN_SEQ";
inline constexpr const char* kMetaBatchId = "_LB_BATCH_ID";
inline constexpr const char* kMetaUnchanged = "_LB_UNCHANGED";
inline constexpr std::size_t kMetaColumnCount = 5;

enum class NameCase {
  as_is,      // object stores and engines that are case-sensitive
  upper_case  // Snowflake, whose unquoted identifiers fold to upper
};

// Column names for a journal file: the relation's own, then the metadata columns.
std::vector<std::string> journal_column_names(const RelationInfo& rel, NameCase name_case);

// Encodes the batches as one Parquet file (zstd).
//
// Every row is written — no dedup. The journal must carry the full history for the
// reader to be able to resolve it; collapsing here would silently decide the
// reader's semantics for it.
//
// A cell that is NULL and a cell that is unchanged-TOAST are both written as NULL,
// exactly as in the Postgres sink's staging: the mask is the only thing that
// distinguishes them, and it has to survive into the file because nothing on the
// write side of an append-only sink knows the previous value.
std::string journal_parquet(const RelationInfo& rel,
                            const std::vector<const ColumnBatch*>& batches, NameCase name_case);

}  // namespace lb::sink
