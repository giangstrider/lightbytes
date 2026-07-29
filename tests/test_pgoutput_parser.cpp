#include "lb/pgoutput/parser.hpp"

#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "lb_test.hpp"

namespace {

using lb::pgoutput::CellKind;
using lb::pgoutput::Msg;
using lb::pgoutput::OldImage;

// Builds synthetic pgoutput frames byte-by-byte (big-endian, like the wire).
class FrameBuilder {
 public:
  FrameBuilder& u8(std::uint8_t v) {
    buf_.push_back(static_cast<std::byte>(v));
    return *this;
  }
  FrameBuilder& ch(char c) { return u8(static_cast<std::uint8_t>(c)); }
  FrameBuilder& u16(std::uint16_t v) { return u8(v >> 8).u8(v & 0xFF); }
  FrameBuilder& u32(std::uint32_t v) { return u16(v >> 16).u16(v & 0xFFFF); }
  FrameBuilder& u64(std::uint64_t v) { return u32(v >> 32).u32(v & 0xFFFFFFFF); }
  FrameBuilder& i64(std::int64_t v) { return u64(static_cast<std::uint64_t>(v)); }
  FrameBuilder& cstr(std::string_view s) {
    for (const char c : s) ch(c);
    return u8(0);
  }
  FrameBuilder& raw(std::string_view s) {
    for (const char c : s) ch(c);
    return *this;
  }
  // Cell helpers for TupleData
  FrameBuilder& cell_text(std::string_view v) {
    return ch('t').u32(static_cast<std::uint32_t>(v.size())).raw(v);
  }
  FrameBuilder& cell_null() { return ch('n'); }
  FrameBuilder& cell_toast() { return ch('u'); }

  std::span<const std::byte> frame() const { return buf_; }

 private:
  std::vector<std::byte> buf_;
};

std::string cell_str(const lb::pgoutput::Cell& c) {
  return std::string(reinterpret_cast<const char*>(c.data.data()), c.data.size());
}

}  // namespace

LB_TEST(parse_begin) {
  FrameBuilder f;
  f.ch('B').u64(0x16B374).i64(772396800000000).u32(1234);
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* b = std::get_if<lb::pgoutput::BeginMsg>(&*msg);
  LB_CHECK(b != nullptr);
  if (b) {
    LB_CHECK(b->final_lsn.value == 0x16B374u);
    LB_CHECK(b->commit_ts_us == 772396800000000);
    LB_CHECK(b->xid == 1234u);
  }
}

LB_TEST(parse_commit) {
  FrameBuilder f;
  f.ch('C').u8(0).u64(0x1000).u64(0x1100).i64(99);
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* c = std::get_if<lb::pgoutput::CommitMsg>(&*msg);
  LB_CHECK(c != nullptr);
  if (c) {
    LB_CHECK(c->commit_lsn.value == 0x1000u);
    LB_CHECK(c->end_lsn.value == 0x1100u);
  }
}

LB_TEST(parse_relation) {
  FrameBuilder f;
  f.ch('R').u32(16384).cstr("public").cstr("users").ch('d').u16(3);
  f.u8(1).cstr("id").u32(20).u32(static_cast<std::uint32_t>(-1));      // key, int8
  f.u8(0).cstr("email").u32(25).u32(static_cast<std::uint32_t>(-1));   // text
  f.u8(0).cstr("payload").u32(25).u32(static_cast<std::uint32_t>(-1));
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* r = std::get_if<lb::pgoutput::RelationMsg>(&*msg);
  LB_CHECK(r != nullptr);
  if (r) {
    LB_CHECK(r->rel_id == 16384u);
    LB_CHECK(r->ns == "public");
    LB_CHECK(r->name == "users");
    LB_CHECK(r->replident == 'd');
    LB_CHECK(r->columns.size() == 3);
    LB_CHECK(r->columns[0].name == "id");
    LB_CHECK(r->columns[0].is_key);
    LB_CHECK(r->columns[0].source_type_id == 20u);
    LB_CHECK(!r->columns[1].is_key);
    LB_CHECK(r->columns[1].name == "email");
    // The decoder classifies as it parses, so a sink with no Postgres to ask
    // still gets a type. int8 -> int64, text -> string.
    LB_CHECK(r->columns[0].logical.kind == lb::LogicalKind::int64);
    LB_CHECK(r->columns[1].logical.kind == lb::LogicalKind::string);
    LB_CHECK(r->source == lb::SourceKind::postgres);
  }
}

LB_TEST(parse_insert_with_cells) {
  FrameBuilder f;
  f.ch('I').u32(16384).ch('N').u16(3);
  f.cell_text("42").cell_null().cell_text("hello");
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* ins = std::get_if<lb::pgoutput::InsertMsg>(&*msg);
  LB_CHECK(ins != nullptr);
  if (ins) {
    LB_CHECK(ins->rel_oid == 16384u);
    LB_CHECK(ins->new_tuple.cells.size() == 3);
    LB_CHECK(ins->new_tuple.cells[0].kind == CellKind::text);
    LB_CHECK(cell_str(ins->new_tuple.cells[0]) == "42");
    LB_CHECK(ins->new_tuple.cells[1].kind == CellKind::null);
    LB_CHECK(cell_str(ins->new_tuple.cells[2]) == "hello");
  }
}

LB_TEST(parse_update_with_key_old_image) {
  FrameBuilder f;
  f.ch('U').u32(16384);
  f.ch('K').u16(1).cell_text("42");                       // old key tuple
  f.ch('N').u16(3).cell_text("42").cell_text("new@x.io").cell_toast();
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* u = std::get_if<lb::pgoutput::UpdateMsg>(&*msg);
  LB_CHECK(u != nullptr);
  if (u) {
    LB_CHECK(u->old_image == OldImage::key);
    LB_CHECK(u->old_tuple.has_value());
    LB_CHECK(u->old_tuple->cells.size() == 1);
    LB_CHECK(u->new_tuple.cells.size() == 3);
    // The third state: unchanged TOAST must be distinguishable from NULL.
    LB_CHECK(u->new_tuple.cells[2].kind == CellKind::unchanged_toast);
    LB_CHECK(u->new_tuple.cells[2].kind != CellKind::null);
  }
}

LB_TEST(parse_update_without_old_image) {
  FrameBuilder f;
  f.ch('U').u32(16384).ch('N').u16(1).cell_text("v");
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* u = std::get_if<lb::pgoutput::UpdateMsg>(&*msg);
  LB_CHECK(u != nullptr);
  if (u) {
    LB_CHECK(u->old_image == OldImage::none);
    LB_CHECK(!u->old_tuple.has_value());
  }
}

LB_TEST(parse_delete_full_old_image) {
  FrameBuilder f;
  f.ch('D').u32(16384).ch('O').u16(2).cell_text("42").cell_text("bye@x.io");
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* d = std::get_if<lb::pgoutput::DeleteMsg>(&*msg);
  LB_CHECK(d != nullptr);
  if (d) {
    LB_CHECK(d->old_image == OldImage::full);
    LB_CHECK(d->old_tuple.cells.size() == 2);
  }
}

LB_TEST(parse_truncate) {
  FrameBuilder f;
  f.ch('T').u32(2).u8(1).u32(16384).u32(16385);
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* t = std::get_if<lb::pgoutput::TruncateMsg>(&*msg);
  LB_CHECK(t != nullptr);
  if (t) {
    LB_CHECK(t->options == 1);
    LB_CHECK(t->rel_oids.size() == 2);
    LB_CHECK(t->rel_oids[1] == 16385u);
  }
}

LB_TEST(parse_logical_message) {
  FrameBuilder f;
  f.ch('M').u8(1).u64(0x2000).cstr("lb_heartbeat").u32(4).raw("ping");
  const auto msg = lb::pgoutput::parse(f.frame());
  LB_CHECK(msg.has_value());
  const auto* m = std::get_if<lb::pgoutput::LogicalMsg>(&*msg);
  LB_CHECK(m != nullptr);
  if (m) {
    LB_CHECK(m->prefix == "lb_heartbeat");
    LB_CHECK(m->content.size() == 4);
  }
}

LB_TEST(parse_rejects_malformed) {
  // Truncated cell payload: declares 10 bytes, provides 2.
  FrameBuilder truncated_cell;
  truncated_cell.ch('I').u32(1).ch('N').u16(1).ch('t').u32(10).raw("xx");
  LB_CHECK(!lb::pgoutput::parse(truncated_cell.frame()).has_value());

  // Unknown cell tag.
  FrameBuilder bad_cell;
  bad_cell.ch('I').u32(1).ch('N').u16(1).ch('z');
  LB_CHECK(!lb::pgoutput::parse(bad_cell.frame()).has_value());

  // Relation with unterminated string.
  FrameBuilder bad_rel;
  bad_rel.ch('R').u32(1).raw("public");  // no NUL, nothing after
  LB_CHECK(!lb::pgoutput::parse(bad_rel.frame()).has_value());

  // Truncate declaring more oids than the frame holds.
  FrameBuilder bad_trunc;
  bad_trunc.ch('T').u32(1000000).u8(0).u32(1);
  LB_CHECK(!lb::pgoutput::parse(bad_trunc.frame()).has_value());

  // Delete without an old image is a protocol violation.
  FrameBuilder bad_del;
  bad_del.ch('D').u32(1).ch('N').u16(0);
  LB_CHECK(!lb::pgoutput::parse(bad_del.frame()).has_value());

  // Two-phase messages stay unsupported (the slot is created without them).
  FrameBuilder prepared;
  prepared.ch('P').u8(0).u64(1).u64(2).i64(3).u32(4).cstr("gid");
  LB_CHECK(!lb::pgoutput::parse(prepared.frame()).has_value());
}

LB_TEST(parse_cells_are_views_into_frame) {
  FrameBuilder f;
  f.ch('I').u32(1).ch('N').u16(1).cell_text("zerocopy");
  const auto frame = f.frame();
  const auto msg = lb::pgoutput::parse(frame);
  LB_CHECK(msg.has_value());
  const auto* ins = std::get_if<lb::pgoutput::InsertMsg>(&*msg);
  LB_CHECK(ins != nullptr);
  if (ins) {
    const auto& cell = ins->new_tuple.cells[0];
    // The span must point INTO the frame buffer — zero copies.
    LB_CHECK(cell.data.data() >= frame.data());
    LB_CHECK(cell.data.data() + cell.data.size() <= frame.data() + frame.size());
  }
}

// --- protocol v2 streamed transactions --------------------------------------

LB_TEST(parse_stream_start_stop_commit_abort) {
  FrameBuilder start;
  start.ch('S').u32(77).u8(1);
  const auto s = lb::pgoutput::parse(start.frame());
  LB_CHECK(s.has_value());
  if (s) {
    const auto* m = std::get_if<lb::pgoutput::StreamStartMsg>(&*s);
    LB_CHECK(m != nullptr);
    if (m) {
      LB_CHECK(m->xid == 77u);
      LB_CHECK(m->first_segment);
    }
  }

  FrameBuilder stop;
  stop.ch('E');
  const auto e = lb::pgoutput::parse(stop.frame());
  LB_CHECK(e.has_value());
  if (e) LB_CHECK(std::get_if<lb::pgoutput::StreamStopMsg>(&*e) != nullptr);

  FrameBuilder sc;
  sc.ch('c').u32(77).u8(0).u64(0xABCD).u64(0xABCE).i64(999);
  const auto c = lb::pgoutput::parse(sc.frame());
  LB_CHECK(c.has_value());
  if (c) {
    const auto* m = std::get_if<lb::pgoutput::StreamCommitMsg>(&*c);
    LB_CHECK(m != nullptr);
    if (m) {
      LB_CHECK(m->xid == 77u);
      LB_CHECK(m->commit_lsn.value == 0xABCDu);
      LB_CHECK(m->commit_ts_us == 999);
    }
  }

  FrameBuilder ab;
  ab.ch('A').u32(77).u32(78);
  const auto a = lb::pgoutput::parse(ab.frame());
  LB_CHECK(a.has_value());
  if (a) {
    const auto* m = std::get_if<lb::pgoutput::StreamAbortMsg>(&*a);
    LB_CHECK(m != nullptr);
    if (m) {
      LB_CHECK(m->xid == 77u);
      LB_CHECK(m->sub_xid == 78u);
    }
  }
}

LB_TEST(parse_streamed_dml_carries_xid_prefix) {
  // Inside a stream an Insert is: tag, xid, relOid, 'N', tuple.
  FrameBuilder f;
  f.ch('I').u32(999).u32(16384).ch('N').u16(1).cell_text("streamed");
  const auto msg = lb::pgoutput::parse(f.frame(), /*in_stream=*/true);
  LB_CHECK(msg.has_value());
  if (msg) {
    const auto* ins = std::get_if<lb::pgoutput::InsertMsg>(&*msg);
    LB_CHECK(ins != nullptr);
    if (ins) {
      LB_CHECK(ins->rel_oid == 16384u);
      LB_CHECK(cell_str(ins->new_tuple.cells[0]) == "streamed");
    }
  }
  // Parsing the same bytes without stream context misreads the xid as the oid,
  // which is exactly why the caller's state has to be threaded through.
  const auto wrong = lb::pgoutput::parse(f.frame(), /*in_stream=*/false);
  if (wrong.has_value()) {
    const auto* ins = std::get_if<lb::pgoutput::InsertMsg>(&*wrong);
    if (ins) LB_CHECK(ins->rel_oid != 16384u);
  }
}
