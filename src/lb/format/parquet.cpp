#include "lb/format/parquet.hpp"

#include <zstd.h>

#include <cstring>

#include "lb/format/thrift.hpp"

namespace lb::format {

namespace {

// parquet.thrift enum values.
constexpr std::int32_t kTypeByteArray = 6;
constexpr std::int32_t kRepetitionOptional = 1;
constexpr std::int32_t kConvertedTypeUtf8 = 0;
constexpr std::int32_t kEncodingPlain = 0;
constexpr std::int32_t kEncodingRle = 3;
constexpr std::int32_t kCodecUncompressed = 0;
constexpr std::int32_t kCodecZstd = 6;
constexpr std::int32_t kPageTypeData = 0;

void put_le32(std::string& out, std::uint32_t v) {
  out.push_back(static_cast<char>(v & 0xFF));
  out.push_back(static_cast<char>((v >> 8) & 0xFF));
  out.push_back(static_cast<char>((v >> 16) & 0xFF));
  out.push_back(static_cast<char>((v >> 24) & 0xFF));
}

void put_varint(std::string& out, std::uint64_t v) {
  while (v > 0x7F) {
    out.push_back(static_cast<char>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v & 0x7F));
}

}  // namespace

std::string encode_rle_levels(const std::vector<std::uint8_t>& levels) {
  // Bit width 1, so an RLE run is: varint header (run_length << 1) followed by
  // one byte holding the repeated value. Runs of equal levels are the common
  // case by far (all-present or all-null stretches).
  std::string out;
  std::size_t i = 0;
  while (i < levels.size()) {
    const std::uint8_t value = levels[i];
    std::size_t run = 1;
    while (i + run < levels.size() && levels[i + run] == value) ++run;
    put_varint(out, run << 1);  // low bit 0 = RLE run
    out.push_back(static_cast<char>(value));
    i += run;
  }
  return out;
}

std::string zstd_compress(std::string_view input) {
  const std::size_t bound = ZSTD_compressBound(input.size());
  std::string out(bound, '\0');
  const std::size_t n = ZSTD_compress(out.data(), bound, input.data(), input.size(), 1);
  if (ZSTD_isError(n) != 0u) return std::string(input);  // fall back to raw
  out.resize(n);
  return out;
}

ParquetWriter::ParquetWriter(std::vector<std::string> column_names, Compression compression)
    : compression_(compression) {
  columns_.reserve(column_names.size());
  for (auto& name : column_names) {
    Column c;
    c.name = std::move(name);
    columns_.push_back(std::move(c));
  }
}

void ParquetWriter::append_row(const std::vector<const std::string*>& values) {
  for (std::size_t i = 0; i < columns_.size(); ++i) {
    Column& col = columns_[i];
    const std::string* v = i < values.size() ? values[i] : nullptr;
    if (v == nullptr) {
      col.def_levels.push_back(0);
      continue;
    }
    col.def_levels.push_back(1);
    put_le32(col.values, static_cast<std::uint32_t>(v->size()));
    col.values.append(*v);
  }
  ++rows_;
}

std::string ParquetWriter::finish() {
  std::string file = "PAR1";

  struct ChunkMeta {
    std::int64_t data_page_offset = 0;
    std::int64_t total_compressed = 0;
    std::int64_t total_uncompressed = 0;
    std::int64_t num_values = 0;
  };
  std::vector<ChunkMeta> chunks(columns_.size());

  for (std::size_t i = 0; i < columns_.size(); ++i) {
    Column& col = columns_[i];

    // Data page v1 body: def levels (RLE, length-prefixed) then PLAIN values.
    std::string body;
    const std::string levels = encode_rle_levels(col.def_levels);
    put_le32(body, static_cast<std::uint32_t>(levels.size()));
    body += levels;
    body += col.values;

    const std::size_t uncompressed = body.size();
    std::string payload =
        compression_ == Compression::zstd ? zstd_compress(body) : std::move(body);

    ThriftWriter header;
    header.struct_begin();
    header.field_i32(1, kPageTypeData);
    header.field_i32(2, static_cast<std::int32_t>(uncompressed));
    header.field_i32(3, static_cast<std::int32_t>(payload.size()));
    header.field_struct_begin(5);  // DataPageHeader
    header.field_i32(1, static_cast<std::int32_t>(rows_));
    header.field_i32(2, kEncodingPlain);            // values
    header.field_i32(3, kEncodingRle);              // definition levels
    header.field_i32(4, kEncodingRle);              // repetition levels
    header.struct_end();
    header.struct_end();

    chunks[i].data_page_offset = static_cast<std::int64_t>(file.size());
    file += header.bytes();
    file += payload;
    chunks[i].total_compressed =
        static_cast<std::int64_t>(header.size() + payload.size());
    chunks[i].total_uncompressed = static_cast<std::int64_t>(header.size() + uncompressed);
    chunks[i].num_values = static_cast<std::int64_t>(rows_);
  }

  const auto row_group_end = static_cast<std::int64_t>(file.size());

  // --- FileMetaData ---
  ThriftWriter md;
  md.struct_begin();
  md.field_i32(1, 1);  // version

  // schema: a root element with num_children, then one element per column.
  md.field_list_begin(2, ThriftWriter::kStruct, columns_.size() + 1);
  {
    md.struct_begin();
    md.field_binary(4, "lightbytes");
    md.field_i32(5, static_cast<std::int32_t>(columns_.size()));
    md.struct_end();
  }
  for (const auto& col : columns_) {
    md.struct_begin();
    md.field_i32(1, kTypeByteArray);
    md.field_i32(3, kRepetitionOptional);
    md.field_binary(4, col.name);
    md.field_i32(6, kConvertedTypeUtf8);
    md.struct_end();
  }

  md.field_i64(3, static_cast<std::int64_t>(rows_));

  md.field_list_begin(4, ThriftWriter::kStruct, 1);  // one row group
  {
    md.struct_begin();
    md.field_list_begin(1, ThriftWriter::kStruct, columns_.size());
    for (std::size_t i = 0; i < columns_.size(); ++i) {
      md.struct_begin();
      md.field_i64(2, chunks[i].data_page_offset);  // file_offset
      md.field_struct_begin(3);                     // ColumnMetaData
      md.field_i32(1, kTypeByteArray);
      md.field_list_begin(2, ThriftWriter::kI32, 2);
      md.list_i32(kEncodingPlain);
      md.list_i32(kEncodingRle);
      md.field_list_begin(3, ThriftWriter::kBinary, 1);  // path_in_schema
      md.list_binary(columns_[i].name);
      md.field_i32(4, compression_ == Compression::zstd ? kCodecZstd : kCodecUncompressed);
      md.field_i64(5, chunks[i].num_values);
      md.field_i64(6, chunks[i].total_uncompressed);
      md.field_i64(7, chunks[i].total_compressed);
      md.field_i64(9, chunks[i].data_page_offset);
      md.struct_end();  // ColumnMetaData
      md.struct_end();  // ColumnChunk
    }
    std::int64_t total = 0;
    for (const auto& c : chunks) total += c.total_compressed;
    md.field_i64(2, total);                                 // total_byte_size
    md.field_i64(3, static_cast<std::int64_t>(rows_));      // num_rows
    md.struct_end();  // RowGroup
  }
  (void)row_group_end;

  md.field_binary(6, "lightbytes");  // created_by
  md.struct_end();

  file += md.bytes();
  put_le32(file, static_cast<std::uint32_t>(md.size()));
  file += "PAR1";

  columns_.clear();
  rows_ = 0;
  return file;
}

}  // namespace lb::format
