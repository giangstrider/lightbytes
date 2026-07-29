#include "lb/pgoutput/parser.hpp"

#include <cstring>

#include "lb/pgoutput/frame.hpp"
#include "lb/source/pg_types.hpp"

namespace lb::pgoutput {

namespace {

// Bounds-checked cursor over one frame. Every accessor checks remaining bytes
// and latches failure; callers check ok() once at the end of a parse — this
// keeps the hot path branch-light and makes over-read impossible by
// construction (the property the fuzzer enforces).
class Reader {
 public:
  explicit Reader(std::span<const std::byte> buf) : buf_(buf) {}

  bool ok() const { return ok_; }
  std::size_t remaining() const { return buf_.size() - pos_; }

  std::uint8_t u8() {
    if (!need(1)) return 0;
    return std::to_integer<std::uint8_t>(buf_[pos_++]);
  }

  std::uint16_t u16() {
    if (!need(2)) return 0;
    const auto v = load_be16(buf_.data() + pos_);
    pos_ += 2;
    return v;
  }

  std::uint32_t u32() {
    if (!need(4)) return 0;
    const auto v = load_be32(buf_.data() + pos_);
    pos_ += 4;
    return v;
  }

  std::uint64_t u64() {
    if (!need(8)) return 0;
    const auto v = load_be64(buf_.data() + pos_);
    pos_ += 8;
    return v;
  }

  std::int64_t i64() { return static_cast<std::int64_t>(u64()); }
  std::int32_t i32() { return static_cast<std::int32_t>(u32()); }
  Lsn lsn() { return Lsn{u64()}; }

  // NUL-terminated string; the view excludes the NUL.
  std::string_view cstr() {
    const auto* base = reinterpret_cast<const char*>(buf_.data());
    const auto* nul = static_cast<const char*>(
        std::memchr(base + pos_, '\0', buf_.size() - pos_));
    if (nul == nullptr) {
      ok_ = false;
      return {};
    }
    const std::string_view out(base + pos_, static_cast<std::size_t>(nul - (base + pos_)));
    pos_ = static_cast<std::size_t>(nul - base) + 1;
    return out;
  }

  std::span<const std::byte> bytes(std::size_t n) {
    if (!need(n)) return {};
    const auto out = buf_.subspan(pos_, n);
    pos_ += n;
    return out;
  }

 private:
  bool need(std::size_t n) {
    if (!ok_ || buf_.size() - pos_ < n) {
      ok_ = false;
      return false;
    }
    return true;
  }

  std::span<const std::byte> buf_;
  std::size_t pos_ = 0;
  bool ok_ = true;
};

std::unexpected<Error> malformed(const char* what) {
  return std::unexpected(Error{ErrorClass::decode, std::string("malformed pgoutput: ") + what});
}

bool parse_tuple(Reader& r, TupleData& out) {
  const std::uint16_t ncols = r.u16();
  if (!r.ok()) return false;
  out.cells.clear();
  out.cells.reserve(ncols);
  for (std::uint16_t i = 0; i < ncols; ++i) {
    const auto tag = static_cast<char>(r.u8());
    Cell cell;
    switch (tag) {
      case 'n':
        cell.kind = CellKind::null;
        break;
      case 'u':
        cell.kind = CellKind::unchanged_toast;
        break;
      case 't':
      case 'b': {
        cell.kind = tag == 't' ? CellKind::text : CellKind::binary;
        const std::uint32_t len = r.u32();
        // Postgres caps field size at 1 GiB; anything larger is corruption.
        if (len > (1u << 30)) return false;
        cell.data = r.bytes(len);
        break;
      }
      default:
        return false;
    }
    if (!r.ok()) return false;
    out.cells.push_back(cell);
  }
  return r.ok();
}

std::expected<Msg, Error> parse_begin(Reader& r) {
  BeginMsg m;
  m.final_lsn = r.lsn();
  m.commit_ts_us = r.i64();
  m.xid = r.u32();
  if (!r.ok()) return malformed("Begin");
  return m;
}

std::expected<Msg, Error> parse_commit(Reader& r) {
  CommitMsg m;
  m.flags = r.u8();
  m.commit_lsn = r.lsn();
  m.end_lsn = r.lsn();
  m.commit_ts_us = r.i64();
  if (!r.ok()) return malformed("Commit");
  return m;
}

std::expected<Msg, Error> parse_origin(Reader& r) {
  OriginMsg m;
  m.commit_lsn = r.lsn();
  m.name = r.cstr();
  if (!r.ok()) return malformed("Origin");
  return m;
}

std::expected<Msg, Error> parse_relation(Reader& r) {
  RelationMsg m;
  m.rel_id = r.u32();
  m.ns = std::string(r.cstr());
  m.name = std::string(r.cstr());
  m.replident = static_cast<char>(r.u8());
  const std::uint16_t ncols = r.u16();
  if (!r.ok()) return malformed("Relation header");
  m.columns.reserve(ncols);
  for (std::uint16_t i = 0; i < ncols; ++i) {
    RelationColumn col;
    col.is_key = (r.u8() & 0x01) != 0;
    col.name = std::string(r.cstr());
    col.source_type_id = r.u32();
    col.source_type_mod = r.i32();
    // Classified here because the source is what knows its own type system; the
    // relation cache and the sinks stay free of Postgres vocabulary. Relation
    // messages arrive once per relation per schema change, so the cost is noise.
    col.logical = source::logical_type_from_pg(col.source_type_id, col.source_type_mod);
    if (!r.ok()) return malformed("Relation column");
    m.columns.push_back(std::move(col));
  }
  return m;
}

std::expected<Msg, Error> parse_type(Reader& r) {
  TypeMsg m;
  m.type_oid = r.u32();
  m.ns = r.cstr();
  m.name = r.cstr();
  if (!r.ok()) return malformed("Type");
  return m;
}

std::expected<Msg, Error> parse_insert(Reader& r) {
  InsertMsg m;
  m.rel_oid = r.u32();
  const auto tag = static_cast<char>(r.u8());
  if (!r.ok() || tag != 'N') return malformed("Insert (expected 'N' tuple)");
  if (!parse_tuple(r, m.new_tuple)) return malformed("Insert tuple");
  return m;
}

std::expected<Msg, Error> parse_update(Reader& r) {
  UpdateMsg m;
  m.rel_oid = r.u32();
  auto tag = static_cast<char>(r.u8());
  if (!r.ok()) return malformed("Update");
  if (tag == 'K' || tag == 'O') {
    m.old_image = tag == 'K' ? OldImage::key : OldImage::full;
    TupleData old_tuple;
    if (!parse_tuple(r, old_tuple)) return malformed("Update old tuple");
    m.old_tuple = std::move(old_tuple);
    tag = static_cast<char>(r.u8());
    if (!r.ok()) return malformed("Update");
  }
  if (tag != 'N') return malformed("Update (expected 'N' tuple)");
  if (!parse_tuple(r, m.new_tuple)) return malformed("Update new tuple");
  return m;
}

std::expected<Msg, Error> parse_delete(Reader& r) {
  DeleteMsg m;
  m.rel_oid = r.u32();
  const auto tag = static_cast<char>(r.u8());
  if (!r.ok() || (tag != 'K' && tag != 'O')) {
    return malformed("Delete (expected 'K' or 'O' tuple)");
  }
  m.old_image = tag == 'K' ? OldImage::key : OldImage::full;
  if (!parse_tuple(r, m.old_tuple)) return malformed("Delete tuple");
  return m;
}

std::expected<Msg, Error> parse_truncate(Reader& r) {
  TruncateMsg m;
  const std::uint32_t nrels = r.u32();
  m.options = r.u8();
  if (!r.ok()) return malformed("Truncate");
  // Each oid is 4 bytes; reject counts the frame cannot possibly hold.
  if (nrels > r.remaining() / 4) return malformed("Truncate relation count");
  m.rel_oids.reserve(nrels);
  for (std::uint32_t i = 0; i < nrels; ++i) {
    m.rel_oids.push_back(r.u32());
  }
  if (!r.ok()) return malformed("Truncate oids");
  return m;
}

std::expected<Msg, Error> parse_stream_start(Reader& r) {
  StreamStartMsg m;
  m.xid = r.u32();
  m.first_segment = r.u8() != 0;
  if (!r.ok()) return malformed("Stream Start");
  return m;
}

std::expected<Msg, Error> parse_stream_commit(Reader& r) {
  StreamCommitMsg m;
  m.xid = r.u32();
  m.flags = r.u8();
  m.commit_lsn = r.lsn();
  m.end_lsn = r.lsn();
  m.commit_ts_us = r.i64();
  if (!r.ok()) return malformed("Stream Commit");
  return m;
}

std::expected<Msg, Error> parse_stream_abort(Reader& r) {
  StreamAbortMsg m;
  m.xid = r.u32();
  m.sub_xid = r.u32();
  if (!r.ok()) return malformed("Stream Abort");
  return m;
}

std::expected<Msg, Error> parse_logical_message(Reader& r) {
  LogicalMsg m;
  m.flags = r.u8();
  m.lsn = r.lsn();
  m.prefix = r.cstr();
  const std::uint32_t len = r.u32();
  if (!r.ok()) return malformed("Message header");
  if (len > r.remaining()) return malformed("Message content length");
  m.content = r.bytes(len);
  if (!r.ok()) return malformed("Message content");
  return m;
}

}  // namespace

std::expected<Msg, Error> parse(std::span<const std::byte> frame, bool in_stream) {
  const auto info = classify(frame);
  if (!info) return std::unexpected(info.error());

  Reader r(frame.subspan(1));  // past the tag byte

  // Inside a stream every data message is prefixed with its xid, because
  // chunks of different in-progress transactions interleave on the wire.
  if (in_stream) {
    switch (info->type) {
      case MsgType::relation:
      case MsgType::type:
      case MsgType::insert:
      case MsgType::update:
      case MsgType::del:
      case MsgType::truncate:
      case MsgType::message: {
        const auto xid = r.u32();
        (void)xid;  // the caller tracks the current stream's xid
        if (!r.ok()) return malformed("streamed message xid prefix");
        break;
      }
      default:
        break;
    }
  }

  switch (info->type) {
    case MsgType::begin: return parse_begin(r);
    case MsgType::commit: return parse_commit(r);
    case MsgType::origin: return parse_origin(r);
    case MsgType::relation: return parse_relation(r);
    case MsgType::type: return parse_type(r);
    case MsgType::insert: return parse_insert(r);
    case MsgType::update: return parse_update(r);
    case MsgType::del: return parse_delete(r);
    case MsgType::truncate: return parse_truncate(r);
    case MsgType::message: return parse_logical_message(r);
    case MsgType::stream_start: return parse_stream_start(r);
    case MsgType::stream_stop: return StreamStopMsg{};
    case MsgType::stream_commit: return parse_stream_commit(r);
    case MsgType::stream_abort: return parse_stream_abort(r);
    // Two-phase decoding stays off in v1 (DESIGN §14).
    case MsgType::begin_prepare:
    case MsgType::prepare:
    case MsgType::commit_prepared:
    case MsgType::rollback_prepared:
    case MsgType::stream_prepare:
      return std::unexpected(Error{
          ErrorClass::decode,
          "two-phase pgoutput messages are not supported; create the slot without TWO_PHASE"});
  }
  return std::unexpected(Error{ErrorClass::internal, "unreachable: classified unknown tag"});
}

}  // namespace lb::pgoutput
